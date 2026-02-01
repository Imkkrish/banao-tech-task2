# Post-Mortem

## One Scaling Issue Encountered
During load testing with multiple concurrent jobs, Redis stream reads became a bottleneck because the workers were using small batch sizes and frequent `XREADGROUP` calls. This caused elevated Redis CPU usage and increased latency in step completion.

## One Design Decision I Would Change
I would switch from per-job event streams to a shared events stream with job-specific filtering. The per-job stream model is simple but creates a high number of streams under heavy load, which can be operationally expensive and harder to monitor.

## Trade-offs Made During Development
- **Redis Streams vs. Kafka**: Redis was chosen for faster setup and simpler local dev, sacrificing some durability and large-scale throughput.
- **SSE vs. WebSockets**: SSE was chosen for simpler server push, sacrificing bidirectional communication.
- **In-memory orchestration state vs. Redis**: Redis provides durability but adds network overhead; in-memory would be faster but not resilient.
