package ru.neustupov.leontimetask.changelog;

import io.mongock.api.annotations.ChangeUnit;
import io.mongock.api.annotations.Execution;
import io.mongock.api.annotations.RollbackExecution;
import org.springframework.data.mongodb.core.CollectionOptions;
import org.springframework.data.mongodb.core.MongoTemplate;

/**
 * Создаёт capped-коллекцию при старте, если её ещё нет.
 */
@ChangeUnit(id = "create-capped-times", order = "001", author = "leon-time-task")
public class DatabaseChangelog {

    private static final String COLLECTION_NAME = "times";
    private static final long SIZE_BYTES = 100 * 1024 * 1024; // 100Mb
    private static final long MAX_DOCUMENTS = 3_000_000;

    @Execution
    public void createCappedTimes(MongoTemplate mongoTemplate) {
        if (mongoTemplate.collectionExists(COLLECTION_NAME)) {
            return;
        }
        CollectionOptions options = CollectionOptions.empty()
                .capped()
                .size(SIZE_BYTES)
                .maxDocuments(MAX_DOCUMENTS);
        mongoTemplate.createCollection(COLLECTION_NAME, options);
    }

    @RollbackExecution
    public void rollback(MongoTemplate mongoTemplate) {
        if (mongoTemplate.collectionExists(COLLECTION_NAME)) {
            mongoTemplate.dropCollection(COLLECTION_NAME);
        }
    }
}
