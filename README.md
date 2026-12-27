# Pulse: a real-time event pipeline (Kafka + Project Reactor)

A small but complete pipeline, built to teach the two things the NVIDIA Real-Time Data Platform role asks for
that a Spring/SQS background does not cover directly: **Apache Kafka** and **reactive Java (Project Reactor)**.

```
POST /events, /generate
        |
  EventPublisher --(key = userId, acks=all, idempotent)--> [ topic pulse.events, 3 partitions ]
                                                                   |
                                         EventPipeline (reactor-kafka consumer)
                                           groupBy(partition)  -> parallel across partitions
                                             concatMap(handle) -> ordered within a partition
                                               parse -> process (idempotent) -> retry w/ backoff
                                                  |                                  |
                                              StatsService                  [ pulse.events.dlt ]
                                                  |                          (poison / bad JSON)
                                     GET /stats/stream  (SSE, live)
```

> **Status: not compiled by me.** This project was written in an environment that could not download Maven
> dependencies, so I have **not** run `mvn test`. The code was written carefully against the Spring Boot 3.5 /
> reactor-kafka 1.3 APIs, but the first thing to do is run the tests (below). If anything fails to compile or a
> test fails, paste the error back and it gets fixed. Debugging it is itself good practice.

## Prerequisites
Java 21, Maven 3.9+, Docker (only for the live demo; the tests use an in-process broker).

## 1. Run the tests first
```bash
mvn test
```
`ReferenceKatasTest` (Reactor) and `PipelineIntegrationTest` (starts a real Kafka broker inside the JVM) should pass.
`YourKatasTest` is intentionally skipped until you enable it (see Learning path).

## 2. Run it live
```bash
docker compose up -d          # single-node Kafka (KRaft, no ZooKeeper)
mvn spring-boot:run
open http://localhost:8080    # live dashboard (Server-Sent Events)
curl -X POST "localhost:8080/generate?count=5000&flakyRate=0.05&poisonRate=0.01"
curl localhost:8080/stats
curl localhost:8080/dlt
```
Inspect Kafka itself:
```bash
docker exec pulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic pulse.events
docker exec pulse-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group pulse
docker exec pulse-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pulse.events.dlt --from-beginning --property print.headers=true
```
The `--describe --group` output shows **lag per partition**. Watch it while you send 20,000 events.

## Learning path (about 2 days)

**Day 1: read and run.** Read in this order, then run the live demo and watch the lag command while generating load.
1. `service/EventPipeline.java` (the heart; every operator has a comment saying why)
2. `service/EventProcessor.java` (idempotency, retryable vs non-retryable)
3. `config/KafkaConfig.java` (every producer/consumer setting is an interview question)
4. `service/EventPublisher.java`, `service/StatsService.java`, `web/PulseController.java`
5. `src/test/.../PipelineIntegrationTest.java` (what each failure mode looks like as a test)

**Day 2: do the katas, then the exercises.**
1. Open `src/test/java/.../katas/YourKatasTest.java`, delete `@Disabled`, implement `YourKatas.java` until green.
   `mvn test -Dtest=YourKatasTest`. A reference solution is in `src/test/.../ReferenceKatas.java`.
2. Do at least three exercises below. The interview value comes from changing the code and explaining why it behaves as it does.

## Exercises (hardest last)
1. **Watch at-least-once happen.** Send 20,000 events, kill the app with `kill -9` mid-run, restart it. Some events are
   re-read. Why doesn't `processed` go wrong? (The idempotency set is in memory, so it is lost on restart. What does that
   do to the numbers?)
2. **Make idempotency durable.** Replace the in-memory set in `EventProcessor` with a database unique key or Redis
   `SET NX` with a TTL. Repeat exercise 1. Now the numbers stay correct.
3. **Sliding window.** Add "events per second over the last 10 seconds" to `Snapshot` using `window`/`buffer`
   on the hot sink or a ring buffer. Explain which one is cheaper.
4. **Retry topics instead of blocking retries.** Today a retrying record blocks its partition (head-of-line blocking).
   Add `pulse.events.retry` and have `handle` publish failures there instead of sleeping. Name the trade-off (ordering is lost).
5. **Rebalancing.** Run two instances on different ports (`-Dserver.port=8081`). Watch partitions split. Kill one. Then fix
   the known limitation below.
6. **Metrics.** Add Micrometer counters (`processed`, `dlt`, retry count) and a consumer-lag gauge.

## Known limitations (deliberate, so you can fix them)
- `groupBy` per partition never completes its groups when a partition is revoked in a rebalance. Production code completes
  them from a revoke listener (`ReceiverOptions.addRevokeListener`) so a re-assigned partition gets a fresh group.
- Blocking retries (above) and an in-memory idempotency set (above).
- Single broker, replication factor 1.

## Talking about this honestly
This is a **reference/learning project**, not production experience. Say that in interviews. The strong version of the
story is: "I had SQS and Lambda experience, so I built a Kafka/Reactor pipeline to learn partitions, consumer groups,
offset commits and backpressure, and here is what I found." Only put it on your resume after you can run it and explain
every operator in `EventPipeline.handle` without looking. See `docs/INTERVIEW.md`.

## Status

Written as a learning project. The code has not been compiled or run by its author's tooling yet; run `mvn test` first
and fix anything that surfaces. Update this section with what you actually saw.
