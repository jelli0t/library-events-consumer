package com.yellesdev.library_consumer.repository.entity;

import jakarta.persistence.*;
import lombok.*;

@Data
@Entity
@Table(name = "books")
@AllArgsConstructor
@NoArgsConstructor
public class Book {

    @Id
    private Integer id;
    private String title;
    private String author;

    @OneToOne
    @JoinColumn(name = "libraryEventId")
    private LibraryEvent libraryEvent;
}