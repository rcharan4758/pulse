package com.raghu.pulse.katas;

import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** YOUR implementations. Replace each TODO. */
public class YourKatas implements Katas {

    @Override
    public Flux<Integer> evenSquares(Flux<Integer> in) {
        throw new UnsupportedOperationException("TODO: filter + map");
    }

    @Override
    public Flux<List<Integer>> batches(Flux<Integer> in, int size) {
        throw new UnsupportedOperationException("TODO: which operator collects into lists?");
    }

    @Override
    public Mono<String> retryTwice(Supplier<Mono<String>> source) {
        throw new UnsupportedOperationException("TODO: defer + retry");
    }

    @Override
    public Flux<Integer> boundedParallel(Flux<Integer> in, Function<Integer, Mono<Integer>> work, int concurrency) {
        throw new UnsupportedOperationException("TODO: flatMap with a concurrency argument");
    }

    @Override
    public Flux<Integer> latestOnly(Flux<Integer> fast) {
        throw new UnsupportedOperationException("TODO: a backpressure operator");
    }
}
