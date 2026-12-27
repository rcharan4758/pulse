package com.raghu.pulse.service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Service;

import com.raghu.pulse.model.Event;

import reactor.core.publisher.Mono;

/**
 * The business logic for ONE event, including the idempotency check.
 *
 * LEARN: Kafka consumers are at-least-once. After a crash or rebalance the same record can arrive
 * again, so the handler must be idempotent. Here it is an in-memory set. In production it would be a
 * unique key in a database, or Redis SET NX with a TTL. (Exercise 2 in the README.)
 */
@Service
public class EventProcessor {

    private final StatsService stats;
    private final Set<String> processedIds = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

    public EventProcessor(StatsService stats) {
        this.stats = stats;
    }

    public Mono<Void> process(Event event) {
        // defer: run the body per SUBSCRIPTION, so a retry re-executes it (a cold Mono).
        return Mono.defer(() -> {
            if (processedIds.contains(event.id())) {
                stats.duplicate();
                return Mono.empty();
            }

            int attempt = attempts.computeIfAbsent(event.id(), k -> new AtomicInteger()).incrementAndGet();

            switch (event.chaos()) {
                case POISON -> {
                    attempts.remove(event.id());
                    return Mono.error(new NonRetryableException("poison event " + event.id()));
                }
                case FLAKY -> {
                    if (attempt <= 2) {
                        return Mono.error(new IllegalStateException(
                                "transient failure #" + attempt + " for " + event.id()));
                    }
                }
                default -> { /* NONE */ }
            }

            // Mark as processed only AFTER the work succeeded, otherwise a failed attempt
            // would make its own retry look like a duplicate.
            processedIds.add(event.id());
            attempts.remove(event.id());
            stats.record(event);
            return Mono.empty();
        });
    }
}
