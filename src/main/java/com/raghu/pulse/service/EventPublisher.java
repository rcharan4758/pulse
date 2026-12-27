package com.raghu.pulse.service;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.raghu.pulse.config.PulseProperties;
import com.raghu.pulse.model.Event;

import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

/**
 * Publishes events to Kafka.
 *
 * LEARN: the record KEY is the userId. Kafka hashes the key to pick a partition, so all events of one
 * user land in the same partition and are consumed IN ORDER. Order is only guaranteed within a partition.
 */
@Service
public class EventPublisher {

    private final KafkaSender<String, String> sender;
    private final ObjectMapper mapper;
    private final PulseProperties props;

    public EventPublisher(KafkaSender<String, String> sender, ObjectMapper mapper, PulseProperties props) {
        this.sender = sender;
        this.mapper = mapper;
        this.props = props;
    }

    /** Sends the whole stream and emits how many records the broker acknowledged. */
    public Mono<Long> publish(Flux<Event> events) {
        Flux<SenderRecord<String, String, String>> records = events.map(e ->
                SenderRecord.create(new ProducerRecord<>(props.topic(), e.userId(), toJson(e)), e.id()));

        return sender.send(records)
                .map(result -> {
                    // Send failures arrive as a value (SenderResult.exception), not as an onError signal.
                    if (result.exception() != null) {
                        throw Exceptions.propagate(result.exception());
                    }
                    return result;
                })
                .count();
    }

    private String toJson(Event e) {
        try {
            return mapper.writeValueAsString(e);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Cannot serialize event " + e.id(), ex);
        }
    }
}
