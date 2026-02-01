import json
from typing import Any, Dict, List, Optional, Tuple
from redis.asyncio import Redis
from .config import settings


AGENTS = ["retriever", "analyzer", "writer"]


def task_stream(agent: str) -> str:
    return f"tasks:{agent}"


def event_stream(job_id: str) -> str:
    return f"events:{job_id}"


def job_key(job_id: str) -> str:
    return f"job:{job_id}"


def outputs_key(job_id: str) -> str:
    return f"job:{job_id}:outputs"


async def get_redis() -> Redis:
    return Redis.from_url(settings.redis_url, decode_responses=True)


async def init_streams(redis: Redis) -> None:
    for agent in AGENTS:
        stream = task_stream(agent)
        group = f"{agent}-group"
        try:
            await redis.xgroup_create(stream, group, id="0-0", mkstream=True)
        except Exception:
            pass


async def enqueue_task(redis: Redis, agent: str, payload: Dict[str, Any]) -> str:
    stream = task_stream(agent)
    return await redis.xadd(stream, {"payload": json.dumps(payload)})


async def append_event(redis: Redis, job_id: str, event: Dict[str, Any]) -> str:
    stream = event_stream(job_id)
    return await redis.xadd(stream, {"event": json.dumps(event)})


async def set_job_state(redis: Redis, job_id: str, data: Dict[str, Any]) -> None:
    await redis.hset(job_key(job_id), mapping=data)


async def get_job_state(redis: Redis, job_id: str) -> Dict[str, Any]:
    return await redis.hgetall(job_key(job_id))


async def append_output(redis: Redis, job_id: str, output: Dict[str, Any]) -> None:
    await redis.rpush(outputs_key(job_id), json.dumps(output))


async def get_outputs(redis: Redis, job_id: str) -> List[Dict[str, Any]]:
    raw = await redis.lrange(outputs_key(job_id), 0, -1)
    return [json.loads(item) for item in raw]


async def read_batch(
    redis: Redis,
    agent: str,
    consumer: str,
    count: int,
    block_ms: int = 5000,
) -> List[Tuple[str, Dict[str, Any]]]:
    stream = task_stream(agent)
    group = f"{agent}-group"
    response = await redis.xreadgroup(
        groupname=group,
        consumername=consumer,
        streams={stream: ">"},
        count=count,
        block=block_ms,
    )
    messages: List[Tuple[str, Dict[str, Any]]] = []
    if response:
        _, entries = response[0]
        for message_id, fields in entries:
            messages.append((message_id, fields))
    return messages


async def ack(redis: Redis, agent: str, message_id: str) -> None:
    stream = task_stream(agent)
    group = f"{agent}-group"
    await redis.xack(stream, group, message_id)
