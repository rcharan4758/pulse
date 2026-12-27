package com.raghu.pulse.web;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

import com.raghu.pulse.model.DltEntry;
import com.raghu.pulse.model.Event;
import com.raghu.pulse.model.Event.Chaos;
import com.raghu.pulse.model.Snapshot;
import com.raghu.pulse.service.EventPublisher;
import com.raghu.pulse.service.StatsService;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@RestController
public class PulseController {

    private static final String[] TYPES = {"VIEW", "CLICK", "PURCHASE", "REFUND"};

    private final EventPublisher publisher;
    private final StatsService stats;
    private final Random random = new Random();

    public PulseController(EventPublisher publisher, StatsService stats) {
        this.publisher = publisher;
        this.stats = stats;
    }

    /** Publish one event. Returns once Kafka has acknowledged it (acks=all). */
    @PostMapping("/events")
    public Mono<Map<String, String>> publish(@RequestBody Event event) {
        return publisher.publish(Flux.just(event))
                .thenReturn(Map.of("status", "accepted", "id", event.id()));
    }

    /** Generate load: /generate?count=5000&flakyRate=0.05&poisonRate=0.01 */
    @PostMapping("/generate")
    public Mono<Map<String, Object>> generate(
            @RequestParam(defaultValue = "1000") int count,
            @RequestParam(defaultValue = "0.02") double flakyRate,
            @RequestParam(defaultValue = "0.005") double poisonRate) {
        if (count < 1 || count > 200_000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "count must be 1..200000");
        }
        AtomicInteger flaky = new AtomicInteger();
        AtomicInteger poison = new AtomicInteger();

        // Flux.range + map is LAZY: events are created as the sender asks for them (backpressure again).
        Flux<Event> events = Flux.range(0, count).map(i -> {
            double r = random.nextDouble();
            Chaos chaos = r < poisonRate ? Chaos.POISON : (r < poisonRate + flakyRate ? Chaos.FLAKY : Chaos.NONE);
            if (chaos == Chaos.POISON) poison.incrementAndGet();
            if (chaos == Chaos.FLAKY) flaky.incrementAndGet();
            String type = TYPES[random.nextInt(TYPES.length)];
            long amount = ("PURCHASE".equals(type) || "REFUND".equals(type)) ? 500 + random.nextInt(9500) : 0;
            return new Event(null, "user-" + random.nextInt(50), type, amount, null, chaos);
        });

        return publisher.publish(events).map(sent -> Map.<String, Object>of(
                "sent", sent, "flaky", flaky.get(), "poison", poison.get()));
    }

    @GetMapping("/stats")
    public Mono<Snapshot> snapshot() {
        return Mono.fromSupplier(stats::snapshot);
    }

    /** Server-Sent Events: the browser keeps the connection open and we push a snapshot every 500 ms. */
    @GetMapping(value = "/stats/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Snapshot> stream() {
        return stats.stream();
    }

    @GetMapping("/dlt")
    public List<DltEntry> deadLetters() {
        return stats.recentDeadLetters();
    }
}
