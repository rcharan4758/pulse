package com.raghu.pulse.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bound from the "pulse" section of application.yml. */
@ConfigurationProperties(prefix = "pulse")
public record PulseProperties(
        String bootstrapServers,
        String topic,
        String dltTopic,
        String groupId,
        int partitions,
        Retry retry) {

    /** maxAttempts = number of RETRIES after the first attempt. */
    public record Retry(int maxAttempts, long backoffMs) {}
}
