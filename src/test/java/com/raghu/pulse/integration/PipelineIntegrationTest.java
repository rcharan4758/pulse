package com.raghu.pulse.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.reactive.server.WebTestClient;

import com.raghu.pulse.config.PulseProperties;
import com.raghu.pulse.model.Event;
import com.raghu.pulse.model.Event.Chaos;
import com.raghu.pulse.model.Snapshot;
import com.raghu.pulse.service.StatsService;

import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/**
 * End-to-end: real Spring context + a real (in-process) Kafka broker.
 * Every test measures DELTAS of the shared counters, so tests do not depend on each other.
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "pulse.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "pulse.group-id=pulse-it",
                "pulse.retry.backoff-ms=10"
        })
@EmbeddedKafka(partitions = 3)
class PipelineIntegrationTest {

    @Autowired WebTestClient client;
    @Autowired StatsService stats;
    @Autowired PulseProperties props;

    private void post(Event e) {
        client.post().uri("/events").bodyValue(e).exchange().expectStatus().isOk();
    }

    @Test
    void processesEventsAndAggregatesRevenue() {
        Snapshot before = stats.snapshot();

        post(new Event(null, "u1", "PURCHASE", 300, null, null));
        post(new Event(null, "u1", "PURCHASE", 200, null, null));
        post(new Event(null, "u2", "VIEW", 0, null, null));

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.processed() - before.processed()).isEqualTo(3);
            assertThat(now.revenueCents() - before.revenueCents()).isEqualTo(500);
        });
    }

    @Test
    void duplicateDeliveryIsProcessedOnce() {
        Snapshot before = stats.snapshot();
        Event e = new Event("dup-1", "u3", "PURCHASE", 100, null, null);

        post(e);
        post(e); // same id again, as after a consumer crash + redelivery

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.processed() - before.processed()).isEqualTo(1);
            assertThat(now.duplicates() - before.duplicates()).isEqualTo(1);
        });
    }

    @Test
    void flakyEventSucceedsAfterRetries() {
        Snapshot before = stats.snapshot();

        post(new Event("flaky-1", "u4", "VIEW", 0, null, Chaos.FLAKY));

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.processed() - before.processed()).isEqualTo(1);
            assertThat(now.deadLettered() - before.deadLettered()).isZero();
        });
    }

    @Test
    void poisonEventGoesStraightToDeadLetterTopic() {
        Snapshot before = stats.snapshot();

        post(new Event("poison-1", "u5", "VIEW", 0, null, Chaos.POISON));

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.deadLettered() - before.deadLettered()).isEqualTo(1);
            assertThat(now.processed() - before.processed()).isZero();
        });
        assertThat(stats.recentDeadLetters()).anyMatch(d -> d.error().contains("poison-1"));
    }

    @Test
    void malformedJsonIsDeadLetteredAndDoesNotBlockThePartition() throws Exception {
        Snapshot before = stats.snapshot();

        Map<String, Object> cfg = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (KafkaProducer<String, String> raw = new KafkaProducer<>(cfg)) {
            raw.send(new ProducerRecord<>(props.topic(), "u6", "{this is not json")).get(10, TimeUnit.SECONDS);
        }
        // A good event behind the bad one on the same key/partition must still get through.
        post(new Event(null, "u6", "VIEW", 0, null, null));

        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.deadLettered() - before.deadLettered()).isEqualTo(1);
            assertThat(now.processed() - before.processed()).isEqualTo(1);
        });
    }

    @Test
    void generatedLoadAccountsForEveryEvent() {
        Snapshot before = stats.snapshot();

        @SuppressWarnings("unchecked")
        Map<String, Object> result = client.post().uri("/generate?count=300&flakyRate=0.1&poisonRate=0.05")
                .exchange().expectStatus().isOk()
                .expectBody(Map.class).returnResult().getResponseBody();

        int sent = ((Number) result.get("sent")).intValue();
        int poison = ((Number) result.get("poison")).intValue();
        assertThat(sent).isEqualTo(300);

        // Nothing lost, nothing double-counted: processed + dead-lettered == sent.
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            Snapshot now = stats.snapshot();
            assertThat(now.processed() - before.processed()).isEqualTo(sent - poison);
            assertThat(now.deadLettered() - before.deadLettered()).isEqualTo(poison);
        });
    }

    @Test
    void liveStatsStreamPushesAnUpdateWhenEventsArrive() {
        Flux<Snapshot> stream = client.get().uri("/stats/stream")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange().expectStatus().isOk()
                .returnResult(Snapshot.class).getResponseBody()
                .take(2);

        StepVerifier.create(stream)
                .expectNextCount(1)                                          // initial snapshot
                .then(() -> post(new Event(null, "u7", "VIEW", 0, null, null)))
                .expectNextCount(1)                                          // sampled update
                .expectComplete()
                .verify(Duration.ofSeconds(20));
    }
}
