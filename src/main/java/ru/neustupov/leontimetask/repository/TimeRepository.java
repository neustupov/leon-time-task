package ru.neustupov.leontimetask.repository;

import org.springframework.data.mongodb.repository.MongoRepository;
import ru.neustupov.leontimetask.model.TimeRecord;

public interface TimeRepository extends MongoRepository<TimeRecord, String> {
}
