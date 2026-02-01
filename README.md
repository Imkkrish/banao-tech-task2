# Agentic AI System for Multi-Step Tasks

## Summary
An agentic AI system that breaks a task into multiple steps and routes them to specialized agents (Retriever, Analyzer, Writer). Communication is asynchronous via Redis Streams, and partial responses are streamed to clients using SSE.

## Features
- Agent-based architecture
- Async pipeline with Redis Streams
- Manual batching with `XREADGROUP COUNT`
- Streaming partial responses (SSE)
- Retry with exponential backoff
- Failure handling

## Project Structure
- app/main.py: FastAPI service
- app/orchestrator.py: task decomposition and orchestration
- app/agents.py: worker logic
- app/queue.py: Redis stream utilities
- app/worker.py: worker runner
- SYSTEM_DESIGN.md: system design
- POSTMORTEM.md: post-mortem

## Setup
1. Start Redis:
   - `docker-compose up -d`
2. Create a Python environment and install dependencies:
   - `pip install -r requirements.txt`
3. Start the API:
   - `uvicorn app.main:app --reload`
4. Start workers (separate terminal):
   - `python -m app.worker`

## API Usage
### Create Task
`POST /tasks`
```json
{ "task": "Design a scalable agentic system" }
```

### Stream Results
`GET /tasks/{job_id}/stream`
- Streams SSE events (`started`, `partial`, `retry`, `completed`, `failed`).

### Get Job State
`GET /tasks/{job_id}`

## Deliverables
- System design document: SYSTEM_DESIGN.md
- Post-mortem document: POSTMORTEM.md

## Notes
- This implementation avoids black-box agent frameworks.
- Manual batching is implemented in app/queue.py via `XREADGROUP COUNT`.
