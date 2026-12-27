package com.raghu.pulse.model;

import java.time.Instant;
import java.util.UUID;

/**
 * The business event that flows through Kafka as JSON.
 *
 * {@code chaos} exists only so you can SEE the failure handling work:
 * FLAKY fails its first two attempts (retry succeeds), POISON always fails (goes to the dead-letter topic).
 */
public record Event(String id, String userId, String type, long amountCents, Instant ts, Chaos chaos) {

    public enum Chaos { NONE, FLAKY, POISON }

    public Event {
        id = (id == null || id.isBlank()) ? UUID.randomUUID().toString() : id;
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId is required");
        }
        type = (type == null || type.isBlank()) ? "VIEW" : type;
        ts = (ts == null) ? Instant.now() : ts;
        chaos = (chaos == null) ? Chaos.NONE : chaos;
    }
}
