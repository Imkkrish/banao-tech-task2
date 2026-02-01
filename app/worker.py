import asyncio
import uuid
from .queue import get_redis, init_streams
from .agents import run_workers


async def main() -> None:
    redis = await get_redis()
    await init_streams(redis)
    consumer = str(uuid.uuid4())
    await run_workers(redis, consumer)


if __name__ == "__main__":
    asyncio.run(main())
