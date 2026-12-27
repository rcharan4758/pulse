package com.raghu.pulse.katas;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

/** The shared specification. Both ReferenceKatasTest and YourKatasTest run these. */
abstract class KataContractTest {

    abstract Katas katas();

    @Test
    void evenSquares() {
        StepVerifier.create(katas().evenSquares(Flux.range(1, 6)))
                .expectNext(4, 16, 36)
                .verifyComplete();
    }

    @Test
    void batches() {
        StepVerifier.create(katas().batches(Flux.range(1, 5), 2))
                .expectNext(List.of(1, 2), List.of(3, 4), List.of(5))
                .verifyComplete();
    }

    @Test
    void retryTwice_succeedsOnThirdAttempt() {
        AtomicInteger calls = new AtomicInteger();
        StepVerifier.create(katas().retryTwice(() ->
                        Mono.defer(() -> calls.incrementAndGet() < 3
                                ? Mono.<String>error(new RuntimeException("boom"))
                                : Mono.just("ok"))))
                .expectNext("ok")
                .verifyComplete();
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void retryTwice_givesUpAndKeepsOriginalError() {
        AtomicInteger calls = new AtomicInteger();
        StepVerifier.create(katas().retryTwice(() ->
                        Mono.<String>fromCallable(() -> {
                            calls.incrementAndGet();
                            throw new IllegalStateException("always");
                        })))
                .expectErrorMatches(e -> e instanceof IllegalStateException && "always".equals(e.getMessage()))
                .verify(Duration.ofSeconds(5));
        assertThat(calls.get()).isEqualTo(3);
    }

    @Test
    void boundedParallel_neverExceedsConcurrency_butDoesRunInParallel() {
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();

        Flux<Integer> result = katas().boundedParallel(Flux.range(1, 20), i ->
                Mono.fromCallable(() -> {
                            int now = inFlight.incrementAndGet();
                            maxInFlight.accumulateAndGet(now, Math::max);
                            return i;
                        })
                        .delayElement(Duration.ofMillis(20))
                        .map(v -> {
                            inFlight.decrementAndGet();
                            return v;
                        }), 4);

        List<Integer> out = result.collectList().block(Duration.ofSeconds(10));

        assertThat(out).containsExactlyInAnyOrderElementsOf(Flux.range(1, 20).collectList().block());
        assertThat(maxInFlight.get()).isLessThanOrEqualTo(4);
        assertThat(maxInFlight.get()).isGreaterThan(1);
    }

    @Test
    void latestOnly_dropsWhatTheSlowSubscriberMissed() {
        // Flux.range emits synchronously, so a synchronous source cannot show "the subscriber was slow":
        // the next request arrives before the next item is produced. Drive the source by hand instead.
        Sinks.Many<Integer> sink = Sinks.many().unicast().onBackpressureBuffer();
        StepVerifier.create(katas().latestOnly(sink.asFlux()), 1)
                .then(() -> sink.tryEmitNext(1))
                .expectNext(1)
                // the subscriber has no demand now, and the source emits 2..100: only the newest may survive
                .then(() -> {
                    for (int i = 2; i <= 100; i++) {
                        sink.tryEmitNext(i);
                    }
                })
                .thenRequest(1)
                .expectNext(100)
                .then(sink::tryEmitComplete)
                .verifyComplete();
    }
}