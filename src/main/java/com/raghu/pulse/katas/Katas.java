package com.raghu.pulse.katas;

import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Five small Project Reactor exercises. Implement them in {@link YourKatas}.
 *
 * To run: open src/test/java/.../katas/YourKatasTest.java, delete the @Disabled line, run it.
 * A finished reference solution lives in src/test (ReferenceKatas) - peek only after you tried.
 */
public interface Katas {

    /** Keep only even numbers, then square them. 1..6 -> 4, 16, 36. */
    Flux<Integer> evenSquares(Flux<Integer> in);

    /** Group the stream into lists of at most {@code size}. 1..5 with size 2 -> [1,2] [3,4] [5]. */
    Flux<List<Integer>> batches(Flux<Integer> in, int size);

    /**
     * Subscribe to the source and, if it errors, try again up to 2 more times (3 attempts total).
     * If it still fails, the ORIGINAL error must come out (not a wrapper).
     * Hint: the supplier must be called again on each attempt - think defer.
     */
    Mono<String> retryTwice(Supplier<Mono<String>> source);

    /**
     * Run {@code work} on every element with at most {@code concurrency} calls in flight at once.
     * Order of results does not matter. This is the same idea as flatMap(..., partitions) in EventPipeline.
     */
    Flux<Integer> boundedParallel(Flux<Integer> in, Function<Integer, Mono<Integer>> work, int concurrency);

    /**
     * The downstream is slower than the upstream. Never buffer: when the subscriber asks for the next item,
     * give it the NEWEST one and drop the ones it missed. (Think a live dashboard.)
     */
    Flux<Integer> latestOnly(Flux<Integer> fast);
}
