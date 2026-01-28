package ru.neustupov.leontimetask.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.neustupov.leontimetask.model.TimeRecord;
import ru.neustupov.leontimetask.repository.TimeRepository;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class TimeServiceOrderTest {

    @Mock
    private TimeRepository repository;

    @Test
    void saveInOrder_resultsInRepositoryCallsInSameOrder() {
        List<Instant> instants = List.of(
                Instant.parse("2025-01-27T12:00:00Z"),
                Instant.parse("2025-01-27T12:00:01Z"),
                Instant.parse("2025-01-27T12:00:02Z")
        );
        ArgumentCaptor<TimeRecord> captor = ArgumentCaptor.forClass(TimeRecord.class);

        for (Instant instant : instants) {
            repository.save(new TimeRecord(instant));
        }
        verify(repository, times(3)).save(captor.capture());

        List<Instant> saved = captor.getAllValues().stream()
                .map(TimeRecord::timestamp)
                .toList();
        assertThat(saved).containsExactlyElementsOf(instants);
    }
}
