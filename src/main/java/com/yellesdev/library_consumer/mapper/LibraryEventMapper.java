package com.yellesdev.library_consumer.mapper;

import com.yellesdev.library_consumer.consumer.dto.BookDTO;
import com.yellesdev.library_consumer.consumer.dto.LibraryEventDTO;
import com.yellesdev.library_consumer.repository.entity.Book;
import com.yellesdev.library_consumer.repository.entity.LibraryEvent;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingConstants;
import org.mapstruct.MappingTarget;

@Mapper(
        componentModel = MappingConstants.ComponentModel.SPRING
)
public interface LibraryEventMapper {

    LibraryEvent map(LibraryEventDTO dto);

    void update(@MappingTarget LibraryEvent event, LibraryEventDTO dto);

    @Mapping(target = "title", source = "name")
    Book map(BookDTO dto);
}
