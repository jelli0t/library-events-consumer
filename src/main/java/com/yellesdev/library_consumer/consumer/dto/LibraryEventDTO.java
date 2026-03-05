package com.yellesdev.library_consumer.consumer.dto;

import com.yellesdev.library_consumer.repository.enums.LibraryEventType;
import lombok.Builder;

import java.io.Serializable;

@Builder
public record LibraryEventDTO(
        Integer id,
        LibraryEventType type,
        BookDTO book
) implements Serializable { }
