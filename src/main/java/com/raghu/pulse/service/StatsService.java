package com.raghu.pulse.service;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.LongAdder;

import org.springframework.stereotype.Service;

import com.raghu.pulse.model.DltEntry;
import com.raghu.pulse.model.Event;
import com.raghu.pulse.model.Snapshot;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * Aggregates what the pipeline has done and publishes it as a live stream.
 *
 * LEARN: the Sinks.Many below is a HOT source. It emits whether or not anyone is subscribed.
 * Each browser that opens /stats/stream subscribes to it; sample() then drops intermediate
 * snapshots so a slow browser never makes the consumer thread wait (lossy backpressure).
 */
@Service
public class StatsService {

    private static final int MAX_DLT_REMEMBERED = 20;

    private final LongAdder processed = new LongAdder();
    private final LongAdder duplicates = new LongAdder();
    private final LongAdder deadLettered = new LongAdder();
    private final LongAdder revenueCents = new LongAdder();
    private final Map<String, LongAdder> byType = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<DltEntry> recentDlt = new ConcurrentLinkedDeque<>();

    // directBestEffort: never blocks the producer side; drops for subscribers that cannot keep up.
    private final Sinks.Many<Snapshot> sink = Sinks.many().multicast().directBestEffort();

    public void record(Event e) {
        processed.increment();
        byType.computeIfAbsent(e.type(), k -> new LongAdder()).increment();
        if ("PURCHASE".equals(e.type())) {
            revenueCents.add(e.amountCents());
        } else if ("REFUND".equals(e.type())) {
            revenueCents.add(-e.amountCents());
        }
        publish();
    }

    public void duplicate() {
        duplicates.increment();
        publish();
    }

    public void deadLettered(DltEntry entry) {
        deadLettered.increment();
        recentDlt.addFirst(entry);
        while (recentDlt.size() > MAX_DLT_REMEMBERED) {
            recentDlt.pollLast();
        }
        publish();
    }

    public Snapshot snapshot() {
        Map<String, Long> types = new TreeMap<>();
        byType.forEach((k, v) -> types.put(k, v.sum()));
        return new Snapshot(processed.sum(), duplicates.sum(), deadLettered.sum(), revenueCents.sum(), types);
    }

    public List<DltEntry> recentDeadLetters() {
        return List.copyOf(recentDlt);
    }

    /** Current snapshot first, then at most one update per 500 ms. */
    public Flux<Snapshot> stream() {
        return Flux.defer(() -> sink.asFlux()
                .sample(Duration.ofMillis(500))
                .startWith(snapshot()));
    }

    private void publish() {
        // Sinks are not thread-safe for concurrent emits, and partitions run on different threads.
        synchronized (sink) {
            sink.tryEmitNext(snapshot());
        }
    }
}
