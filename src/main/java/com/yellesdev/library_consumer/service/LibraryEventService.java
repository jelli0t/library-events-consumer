package com.yellesdev.library_consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yellesdev.library_consumer.consumer.dto.LibraryEventDTO;
import com.yellesdev.library_consumer.mapper.LibraryEventMapper;
import com.yellesdev.library_consumer.repository.LibraryEventRepository;
import com.yellesdev.library_consumer.repository.entity.LibraryEvent;
import jakarta.persistence.EntityNotFoundException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.stereotype.Service;

@Service
public record LibraryEventService(
        LibraryEventRepository repository,
        ObjectMapper objectMapper,
        LibraryEventMapper mapper
) {

    public void processEvent(ConsumerRecord<Integer, String> event) throws JsonProcessingException {
        LibraryEventDTO eventDTO = objectMapper.readValue(event.value(), LibraryEventDTO.class);

        var entity = switch (eventDTO.type()) {
            case NEW -> mapper.map(eventDTO);
            case UPDATE -> {
                validateUpdate(eventDTO);
                var existing = repository.findById(eventDTO.id())
                        .orElseThrow(() ->  new EntityNotFoundException("Event not found"));
                mapper.update(existing, eventDTO);
                yield existing;
            }
        };

        entity.getBook().setLibraryEvent(entity);
        repository.save(entity);
    }

    void validateUpdate(LibraryEventDTO event) {
        if (event == null || event.id() == null) {
            throw new IllegalArgumentException("Library event must have an id");
        }

        if (event.id().intValue() > 500) {
            throw new RecoverableDataAccessException("Library event id must be less than 500");
        }
    }
}
