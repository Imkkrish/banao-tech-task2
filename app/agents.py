import asyncio
import json
from typing import Any, Dict, List, Optional
from redis.asyncio import Redis
from .config import settings
from .queue import (
    AGENTS,
    ack,
    append_event,
    append_output,
    enqueue_task,
    get_outputs,
    get_job_state,
)
from .models import StreamEvent


async def process_retriever(task: str) -> Dict[str, Any]:
    await asyncio.sleep(0.4)
    return {
        "summary": f"Collected references for: {task}",
        "items": ["specs", "constraints", "risks"],
    }


async def process_analyzer(task: str, outputs: List[Dict[str, Any]]) -> Dict[str, Any]:
    await asyncio.sleep(0.6)
    context = ", ".join([o.get("summary", "") for o in outputs])
    return {
        "analysis": f"Analysis based on {context}",
        "assumptions": ["redis available", "async workers running"],
    }


async def process_writer(task: str, outputs: List[Dict[str, Any]]) -> Dict[str, Any]:
    await asyncio.sleep(0.5)
    return {
        "draft": f"Drafted solution outline for: {task}",
        "sections": ["architecture", "async pipeline", "failure handling"],
    }


async def handle_message(redis: Redis, agent: str, payload: Dict[str, Any]) -> None:
    job_id = payload["job_id"]
    task = payload["task"]
    step_index = int(payload["step_index"])
    attempt = int(payload.get("attempt", 0))

    outputs = await get_outputs(redis, job_id)

    try:
        if agent == "retriever":
            result = await process_retriever(task)
        elif agent == "analyzer":
            result = await process_analyzer(task, outputs)
        elif agent == "writer":
            result = await process_writer(task, outputs)
        else:
            raise ValueError(f"Unknown agent {agent}")

        await append_output(
            redis,
            job_id,
            {"agent": agent, "step_index": step_index, **result},
        )

        await append_event(
            redis,
            job_id,
            StreamEvent(
                job_id=job_id,
                type="partial",
                agent=agent,
                step_index=step_index,
                data=result,
            ).model_dump(),
        )

        steps = json.loads((await get_job_state(redis, job_id)).get("steps", "[]"))
        if step_index + 1 < len(steps):
            await enqueue_task(
                redis,
                steps[step_index + 1],
                {
                    "job_id": job_id,
                    "task": task,
                    "step_index": step_index + 1,
                    "attempt": 0,
                },
            )
        else:
            await append_event(
                redis,
                job_id,
                StreamEvent(
                    job_id=job_id,
                    type="completed",
                    data={"status": "done"},
                ).model_dump(),
            )
            await redis.hset(f"job:{job_id}", mapping={"status": "done"})
    except Exception as exc:
        if attempt < settings.max_retries:
            backoff = settings.retry_backoff_seconds * (2**attempt)
            asyncio.create_task(
                schedule_retry(redis, agent, payload, backoff, attempt + 1, str(exc))
            )
        else:
            await append_event(
                redis,
                job_id,
                StreamEvent(
                    job_id=job_id,
                    type="failed",
                    agent=agent,
                    step_index=step_index,
                    data={"error": str(exc)},
                ).model_dump(),
            )
            await redis.hset(f"job:{job_id}", mapping={"status": "failed"})


async def schedule_retry(
    redis: Redis,
    agent: str,
    payload: Dict[str, Any],
    delay: float,
    attempt: int,
    reason: str,
) -> None:
    await asyncio.sleep(delay)
    new_payload = dict(payload)
    new_payload["attempt"] = attempt
    await enqueue_task(redis, agent, new_payload)
    await append_event(
        redis,
        payload["job_id"],
        StreamEvent(
            job_id=payload["job_id"],
            type="retry",
            agent=agent,
            step_index=payload.get("step_index"),
            data={"attempt": attempt, "reason": reason},
        ).model_dump(),
    )


async def worker_loop(redis: Redis, agent: str, consumer: str) -> None:
    while True:
        batch = await read_and_parse(redis, agent, consumer)
        if not batch:
            continue
        for message_id, payload in batch:
            await handle_message(redis, agent, payload)
            await ack(redis, agent, message_id)


async def read_and_parse(
    redis: Redis, agent: str, consumer: str
) -> List[tuple[str, Dict[str, Any]]]:
    from .queue import read_batch

    messages = await read_batch(
        redis,
        agent,
        consumer,
        count=settings.batch_size,
        block_ms=5000,
    )
    parsed: List[tuple[str, Dict[str, Any]]] = []
    for message_id, fields in messages:
        payload = json.loads(fields["payload"])
        parsed.append((message_id, payload))
    return parsed


async def run_workers(redis: Redis, consumer: str) -> None:
    tasks = [worker_loop(redis, agent, f"{consumer}-{agent}") for agent in AGENTS]
    await asyncio.gather(*tasks)
