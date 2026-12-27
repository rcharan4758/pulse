package com.raghu.pulse.config;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverOptions;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;

/**
 * Wires the two reactor-kafka entry points.
 *
 * LEARN: every setting below is an interview topic. Read the comments.
 */
@Configuration
public class KafkaConfig {

    @Bean(destroyMethod = "close")
    KafkaSender<String, String> kafkaSender(PulseProperties props) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        cfg.put(ProducerConfig.CLIENT_ID_CONFIG, "pulse-producer");
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // acks=all: the leader waits for the in-sync replicas before acknowledging (durability).
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        // Idempotent producer: broker de-duplicates producer retries per partition (no dupes, no reordering).
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // linger.ms: wait a few ms so records batch together (throughput vs latency trade-off).
        cfg.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        // maxInFlight caps how many sends are outstanding inside the reactive pipeline (backpressure).
        return KafkaSender.create(SenderOptions.<String, String>create(cfg).maxInFlight(256));
    }

    @Bean
    KafkaReceiver<String, String> kafkaReceiver(PulseProperties props) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.bootstrapServers());
        cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, "pulse-consumer");
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, props.groupId());
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // New consumer group with no committed offset: start from the beginning, not the end.
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);

        ReceiverOptions<String, String> options = ReceiverOptions.<String, String>create(cfg)
                .subscription(List.of(props.topic()))
                // We acknowledge() each record AFTER processing; reactor-kafka commits acknowledged
                // offsets on this interval => at-least-once delivery.
                .commitInterval(Duration.ofMillis(200));
        return KafkaReceiver.create(options);
    }
}
