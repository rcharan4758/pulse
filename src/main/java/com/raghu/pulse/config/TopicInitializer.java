package com.raghu.pulse.config;

import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.springframework.stereotype.Component;

/**
 * Creates the main topic (N partitions) and the dead-letter topic (1 partition) at startup.
 *
 * LEARN: partition count = the ceiling on consumer parallelism inside one consumer group.
 * You can add partitions later but never remove them, and adding them changes key -> partition mapping.
 */
@Component
public class TopicInitializer {

    private final PulseProperties props;

    public TopicInitializer(PulseProperties props) {
        this.props = props;
    }

    /** Blocking on purpose: runs once at startup, before the reactive pipeline subscribes. */
    public void ensureTopics() {
        Map<String, Object> cfg = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        try (Admin admin = Admin.create(cfg)) {
            create(admin, new NewTopic(props.topic(), props.partitions(), (short) 1));
            create(admin, new NewTopic(props.dltTopic(), 1, (short) 1));
        }
    }

    private void create(Admin admin, NewTopic topic) {
        try {
            admin.createTopics(java.util.List.of(topic)).all().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw new IllegalStateException("Could not create topic " + topic.name(), e.getCause());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("Timed out creating topic " + topic.name(), e);
        }
    }
}
