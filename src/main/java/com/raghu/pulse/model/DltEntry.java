package com.raghu.pulse.model;

import java.time.Instant;

/** What we remember about a record that was routed to the dead-letter topic. */
public record DltEntry(String key, String error, String origin, Instant at) {
}
