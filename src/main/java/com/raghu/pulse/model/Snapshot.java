package com.raghu.pulse.model;

import java.util.Map;

/** Point-in-time view of the pipeline, streamed to browsers over SSE. */
public record Snapshot(
        long processed,
        long duplicates,
        long deadLettered,
        long revenueCents,
        Map<String, Long> byType) {
}
