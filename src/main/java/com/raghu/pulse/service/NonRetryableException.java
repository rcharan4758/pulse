package com.raghu.pulse.service;

/**
 * A failure that will never succeed on retry (bad JSON, poison payload).
 * The pipeline skips the retry loop and sends these straight to the dead-letter topic.
 */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}
