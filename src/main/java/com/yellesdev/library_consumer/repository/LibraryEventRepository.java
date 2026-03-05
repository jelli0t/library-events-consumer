package com.yellesdev.library_consumer.repository;

import com.yellesdev.library_consumer.repository.entity.LibraryEvent;
import org.springframework.data.repository.CrudRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface LibraryEventRepository extends CrudRepository<LibraryEvent, Integer> {

}
