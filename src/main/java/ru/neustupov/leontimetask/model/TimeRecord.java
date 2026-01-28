package ru.neustupov.leontimetask.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Document(collection = "times")
public record TimeRecord(
        @Id
        String id,
        Instant timestamp
) {
    public TimeRecord(Instant timestamp) {
        this(null, timestamp);
    }
}
