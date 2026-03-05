package com.yellesdev.library_consumer.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.yellesdev.library_consumer.service.LibraryEventService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class LibraryEventsConsumer {

    private final LibraryEventService service;

    @KafkaListener(
            topics = "${spring.kafka.topic}",
            groupId = "library-events.group"
    )
    public void listenLibraryEvent(ConsumerRecord<Integer, String> event) {

        log.info("Received event: {}", event);
        try {
            service.processEvent(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }
}
