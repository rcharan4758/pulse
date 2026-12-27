package com.raghu.pulse.katas;

import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Reference answers. Try YourKatas first. */
public class ReferenceKatas implements Katas {

    @Override
    public Flux<Integer> evenSquares(Flux<Integer> in) {
        return in.filter(i -> i % 2 == 0).map(i -> i * i);
    }

    @Override
    public Flux<List<Integer>> batches(Flux<Integer> in, int size) {
        return in.buffer(size);
    }

    @Override
    public Mono<String> retryTwice(Supplier<Mono<String>> source) {
        // defer => the supplier is invoked on every (re)subscription; retry(2) => 1 attempt + 2 retries
        return Mono.defer(source).retry(2);
    }

    @Override
    public Flux<Integer> boundedParallel(Flux<Integer> in, Function<Integer, Mono<Integer>> work, int concurrency) {
        return in.flatMap(work, concurrency);
    }

    @Override
    public Flux<Integer> latestOnly(Flux<Integer> fast) {
        return fast.onBackpressureLatest();
    }
}
