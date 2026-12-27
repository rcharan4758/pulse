package com.raghu.pulse.service;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.time.Duration;
import java.time.Instant;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.raghu.pulse.config.PulseProperties;
import com.raghu.pulse.config.TopicInitializer;
import com.raghu.pulse.model.DltEntry;
import com.raghu.pulse.model.Event;

import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;
import reactor.util.retry.Retry;

/**
 * THE CORE OF THE PROJECT: the reactive Kafka consumer.
 *
 * Read handle() first, then start().
 *
 *   receive()                      Flux of records, pulled from Kafka as downstream demand allows
 *     groupBy(partition)           one sub-stream per partition
 *       concatMap(handle)          strictly ONE record at a time per partition => per-partition ORDER,
 *                                  and offsets are acknowledged in order
 *     flatMap(..., partitions)     but different partitions run in PARALLEL
 *
 * Backpressure: Kafka is pull-based. If processing is slow, concatMap stops requesting, the receiver stops
 * polling, and the backlog stays safely in Kafka (visible as consumer lag) instead of piling up in memory.
 */
@Component
public class EventPipeline implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(EventPipeline.class);

    private final KafkaReceiver<String, String> receiver;
    private final KafkaSender<String, String> sender;
    private final EventProcessor processor;
    private final StatsService stats;
    private final TopicInitializer topics;
    private final ObjectMapper mapper;
    private final PulseProperties props;

    private volatile Disposable subscription;

    public EventPipeline(KafkaReceiver<String, String> receiver, KafkaSender<String, String> sender,
                         EventProcessor processor, StatsService stats, TopicInitializer topics,
                         ObjectMapper mapper, PulseProperties props) {
        this.receiver = receiver;
        this.sender = sender;
        this.processor = processor;
        this.stats = stats;
        this.topics = topics;
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    public void start() {
        topics.ensureTopics();

        subscription = receiver.receive()
                .groupBy(rec -> rec.receiverOffset().topicPartition())
                // The flatMap concurrency MUST be >= the number of partitions this instance owns.
                // If it is smaller, some partition groups are never subscribed and silently stall.
                .flatMap(partition -> partition.concatMap(this::handle), props.partitions())
                .doOnError(e -> log.error("Pipeline failed, resubscribing", e))
                // If the stream dies (broker down, DLT send failed) resubscribe with backoff. Uncommitted
                // offsets are re-read, which is exactly why the handler must be idempotent.
                .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(10)))
                .subscribe();
        log.info("Pipeline started on topic {} (group {})", props.topic(), props.groupId());
    }

    private Mono<Void> handle(ReceiverRecord<String, String> rec) {
        return parse(rec.value())
                .flatMap(processor::process)
                // Retry TRANSIENT failures with exponential backoff; give up immediately on permanent ones.
                .retryWhen(Retry.backoff(props.retry().maxAttempts(), Duration.ofMillis(props.retry().backoffMs()))
                        .filter(e -> !(e instanceof NonRetryableException))
                        // Without this, Reactor wraps the cause in RetryExhaustedException.
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                // Anything still failing goes to the dead-letter topic so one bad record cannot block the partition.
                .onErrorResume(e -> deadLetter(rec, e))
                // Only now is the record "done". Acknowledge => offset is committed on the next commit tick.
                .then(Mono.fromRunnable(() -> rec.receiverOffset().acknowledge()));
    }

    private Mono<Event> parse(String json) {
        return Mono.fromCallable(() -> mapper.readValue(json, Event.class))
                .onErrorMap(JsonProcessingException.class, e -> new NonRetryableException("unparseable event", e));
    }

    private Mono<Void> deadLetter(ReceiverRecord<String, String> rec, Throwable error) {
        String origin = rec.topic() + "-" + rec.partition() + "@" + rec.offset();
        ProducerRecord<String, String> out = new ProducerRecord<>(props.dltTopic(), rec.key(), rec.value());
        out.headers().add("x-error", String.valueOf(error).getBytes(UTF_8));
        out.headers().add("x-origin", origin.getBytes(UTF_8));

        return sender.send(Mono.just(SenderRecord.create(out, rec.offset())))
                .next()
                .doOnNext(result -> {
                    if (result.exception() != null) {
                        throw Exceptions.propagate(result.exception());
                    }
                })
                .doOnSuccess(result -> {
                    log.warn("Dead-lettered {} : {}", origin, error.toString());
                    stats.deadLettered(new DltEntry(rec.key(), String.valueOf(error), origin, Instant.now()));
                })
                .then();
    }

    @Override
    public void stop() {
        Disposable s = subscription;
        if (s != null) {
            s.dispose();
        }
    }

    @Override
    public boolean isRunning() {
        Disposable s = subscription;
        return s != null && !s.isDisposed();
    }
}
