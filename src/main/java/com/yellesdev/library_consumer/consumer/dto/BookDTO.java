package com.yellesdev.library_consumer.consumer.dto;

import jakarta.validation.constraints.NotBlank;
import lombok.Builder;

import java.io.Serializable;

@Builder
public record BookDTO(
        Integer id,
        @NotBlank String name,
        @NotBlank String author
) implements Serializable { }
