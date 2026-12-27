# Interview questions this project prepares you for

Each answer points at the code that demonstrates it. Practice saying these aloud, using your SQS/Lambda work at Gartner
as the comparison point where it genuinely applies.

## Kafka

**1. Why is the record keyed by userId?**
Kafka only guarantees ordering within a partition, and the key's hash picks the partition. Same user means same key
means same partition, so one user's events are processed in order, while different users spread across partitions.
Trade-off: a hot key makes a hot partition. (`EventPublisher`)

**2. What delivery guarantee does this pipeline give?**
At-least-once. The offset is committed only after the record is processed (`acknowledge()` at the end of `handle`), so a
crash between processing and commit re-delivers it. Duplicates are therefore possible and the handler is idempotent.
(`EventPipeline.handle`, `EventProcessor`)

**3. How would you get exactly-once?**
Producer idempotence stops duplicates from producer retries (already on in `KafkaConfig`). For read-process-write inside
Kafka you use transactions with consumers on `read_committed`. Exactly-once does not extend to an external system like a
database or an email: there you need an idempotent consumer, which is what this project does.

**4. What do `acks=all` and `enable.idempotence` do?**
`acks=all` makes the leader wait for the in-sync replicas, which protects against losing acknowledged data when a broker
dies. Idempotence gives each producer a sequence number per partition so the broker discards retried duplicates and keeps
order. (`KafkaConfig.kafkaSender`)

**5. What limits consumer parallelism?**
Partitions. Within a consumer group each partition is owned by one consumer, so extra consumers beyond the partition
count sit idle. Here, 3 partitions means 3 records in flight at most. You can add partitions later but never remove them,
and adding them changes which partition a key maps to. (`TopicInitializer`)

**6. Why process one record at a time per partition?**
Kafka stores one committed offset per partition, meaning "everything before this is done". If you processed records
concurrently and acknowledged offset 12 before 10 finished, a crash would lose record 10. `concatMap` per partition
keeps both processing and acknowledgement in order. (`EventPipeline.start`)

**7. How do you handle bad messages?**
Separate permanent from transient failures. Transient errors (a flaky downstream) are retried with exponential backoff.
Permanent ones (invalid JSON, a poison payload) skip retries and go to a dead-letter topic with headers saying why,
so one bad record cannot block the partition forever. (`handle`, `deadLetter`, `NonRetryableException`)

**8. What is consumer lag and why watch it?**
Lag is the log-end offset minus the group's committed offset, per partition. Growing lag means consumers can't keep up.
It is the single most useful health signal for a pipeline. (`kafka-consumer-groups.sh --describe`)

**9. What happens during a rebalance?**
When consumers join or leave, partitions are reassigned. Uncommitted work is re-delivered to the new owner, another reason
for idempotency. Cooperative rebalancing and static membership reduce the disruption.

**10. Why is blocking retry a problem?**
While one record sleeps between retries, everything behind it in that partition waits (head-of-line blocking). Retry
topics avoid that but give up ordering. (Exercise 4.)

## Reactor / reactive

**11. flatMap vs concatMap vs flatMapSequential?**
`flatMap` runs inners concurrently and interleaves results. `concatMap` runs one inner at a time, preserving order.
`flatMapSequential` runs concurrently but emits results in the original order. This project uses both: `flatMap` across
partitions, `concatMap` within one. (`EventPipeline.start`, kata 4)

**12. What is backpressure and where is it here?**
The subscriber tells the publisher how many items it can take (`request(n)`), so a fast producer cannot overwhelm a slow
consumer. Kafka is pull-based, so when processing slows, `concatMap` stops requesting, the poll slows and the backlog stays
in Kafka as lag rather than in heap. Other spots: `maxInFlight` on the sender, the lazy `Flux.range` in `/generate`, and
`sample()` on the dashboard stream, which deliberately drops intermediate updates. (kata 5)

**13. Hot vs cold publishers?**
A cold publisher (`Mono.defer`, `Flux.range`) does its work per subscriber, so a retry re-runs it. A hot one (the `Sinks`
in `StatsService`) emits regardless of subscribers, and late subscribers miss earlier items. This is why `retryTwice`
needs `defer`. (kata 3, `EventProcessor`)

**14. What can go wrong with blocking calls in a reactive app?**
WebFlux runs on a few event-loop threads. A blocking JDBC call or `Thread.sleep` on one of them stalls every request
that thread serves. Offload blocking work to `Schedulers.boundedElastic()` via `subscribeOn`/`publishOn`, and consider
BlockHound in tests.

**15. Why does `Sinks.emit` need synchronization here?**
Sinks require serialized emissions. Different partitions run on different threads and all call `publish()`, so concurrent
`tryEmitNext` calls would fail with a non-serialized-access error. (`StatsService.publish`)

**16. How does a client disconnect propagate?**
When the browser closes the SSE connection, WebFlux cancels the subscription, and `cancel` travels upstream through
`sample` to the sink, so nothing leaks per client. (`/stats/stream`)

## Questions to ask them
- How many partitions do your busiest topics have, and how do you choose keys to avoid hot partitions?
- How do you handle poison messages and replay from a dead-letter topic?
- Which consumers are reactive and which are plain `@KafkaListener`, and why?
