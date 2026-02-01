import asyncio
import json
from typing import AsyncGenerator
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from .config import settings
from .models import TaskRequest, TaskResponse
from .queue import (
    append_event,
    event_stream,
    get_outputs,
    get_redis,
    get_job_state,
    init_streams,
)
from .orchestrator import create_job

app = FastAPI(title="Agentic AI System")


@app.on_event("startup")
async def startup() -> None:
    redis = await get_redis()
    await init_streams(redis)
    await redis.close()


@app.post("/tasks", response_model=TaskResponse)
async def create_task(request: TaskRequest) -> TaskResponse:
    redis = await get_redis()
    try:
        job_id = await create_job(redis, request.task)
        return TaskResponse(job_id=job_id)
    finally:
        await redis.close()


@app.get("/tasks/{job_id}")
async def get_task(job_id: str) -> dict:
    redis = await get_redis()
    try:
        state = await get_job_state(redis, job_id)
        if not state:
            raise HTTPException(status_code=404, detail="Job not found")
        outputs = await get_outputs(redis, job_id)
        return {"job_id": job_id, "state": state, "outputs": outputs}
    finally:
        await redis.close()


@app.get("/tasks/{job_id}/stream")
async def stream_task(job_id: str) -> StreamingResponse:
    redis = await get_redis()
    state = await get_job_state(redis, job_id)
    if not state:
        await redis.close()
        raise HTTPException(status_code=404, detail="Job not found")

    async def event_generator() -> AsyncGenerator[str, None]:
        last_id = "0-0"
        try:
            while True:
                response = await redis.xread(
                    streams={event_stream(job_id): last_id},
                    block=5000,
                    count=10,
                )
                if not response:
                    await asyncio.sleep(0.1)
                    continue
                _, entries = response[0]
                for message_id, fields in entries:
                    last_id = message_id
                    event = json.loads(fields["event"])
                    yield f"data: {json.dumps(event)}\n\n"
                    if event.get("type") in {"completed", "failed"}:
                        return
        finally:
            await redis.close()

    return StreamingResponse(event_generator(), media_type="text/event-stream")
