# System Design Document

## Overview
This system implements an agentic AI pipeline that breaks a complex user task into multiple steps and routes each step to a specialized agent: `Retriever`, `Analyzer`, and `Writer`. Agents communicate via Redis Streams, enabling async processing, manual batching, and fault handling. Partial results are streamed to users via Server-Sent Events (SSE).

## Goals
- Agent-based architecture with clear boundaries.
- Async inference pipeline with message queues.
- Streaming partial responses to the user.
- Retry and failure handling.
- Manual batching logic for efficiency.

## Architecture

### Components
- **API Service (FastAPI)**
  - Accepts user tasks and creates jobs.
  - Exposes `GET /tasks/{job_id}/stream` to stream partial results.
- **Orchestrator**
  - Breaks a task into steps and enqueues the first agent.
  - Maintains job state in Redis.
- **Agents (Workers)**
  - Three specialized workers: `Retriever`, `Analyzer`, `Writer`.
  - Each worker reads from its stream in **batches** using `XREADGROUP COUNT`.
  - Emits partial results to the job event stream.
- **Redis Streams**
  - `tasks:{agent}`: input streams for each agent.
  - `events:{job_id}`: output stream for per-job events.

### Data Flow
1. User submits a task.
2. Orchestrator creates a job and enqueues the `Retriever` step.
3. `Retriever` processes and emits partial results.
4. `Analyzer` runs next using outputs from Redis.
5. `Writer` finalizes and emits a completion event.
6. SSE endpoint streams events to the client.

## Async Pipeline
- Workers run with `asyncio` and process messages concurrently across agents.
- Each worker uses a consumer group and reads **batches** of messages to reduce Redis round-trips.

## Manual Batching
- Implemented in `read_batch()` using `XREADGROUP COUNT=BATCH_SIZE`.
- Batch size is configurable via `BATCH_SIZE`.

## Failure Handling & Retries
- On exception, a task is retried with exponential backoff.
- Max retries controlled by `MAX_RETRIES`.
- Failure events are emitted and job state is marked `failed` when retries exceed the limit.

## Scalability
- Agent workers can be horizontally scaled by increasing consumer instances.
- Redis Streams support multiple consumers per agent.

## Trade-offs
- Redis Streams chosen for simplicity and dev velocity.
- SSE is used for streaming; WebSockets could offer bidirectional control but adds complexity.

## Extension Ideas
- Add a real LLM adapter for each agent.
- Add a UI to visualize steps and partial results.
- Use a dead-letter queue for permanently failed tasks.
