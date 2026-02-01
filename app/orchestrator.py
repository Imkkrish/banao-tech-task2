import json
import uuid
from typing import List
from .queue import enqueue_task, set_job_state, append_event, AGENTS
from .models import StreamEvent
from redis.asyncio import Redis


def build_steps(task: str) -> List[str]:
    return AGENTS.copy()


async def create_job(redis: Redis, task: str) -> str:
    job_id = str(uuid.uuid4())
    steps = build_steps(task)
    await set_job_state(
        redis,
        job_id,
        {
            "task": task,
            "steps": json.dumps(steps),
            "status": "running",
            "current_step": "0",
        },
    )

    await append_event(
        redis,
        job_id,
        StreamEvent(
            job_id=job_id,
            type="started",
            data={"task": task, "steps": steps},
        ).model_dump(),
    )

    await enqueue_task(
        redis,
        steps[0],
        {"job_id": job_id, "task": task, "step_index": 0, "attempt": 0},
    )
    return job_id
