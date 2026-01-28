package ru.neustupov.leontimetask.controller;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import ru.neustupov.leontimetask.model.TimeRecord;
import ru.neustupov.leontimetask.repository.TimeRepository;
import ru.neustupov.leontimetask.service.TimeService;

import java.time.Instant;
import java.util.List;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(TimeController.class)
class TimeControllerTest {

    @Autowired
    private MockMvc mvc;

    @MockBean
    private TimeRepository repository;

    @MockBean
    private TimeService timeService;

    @Test
    void getTimes_returnsAllFromRepository() throws Exception {
        Instant t = Instant.parse("2025-01-27T12:00:00Z");
        List<TimeRecord> records = List.of(
                new TimeRecord("id1", t),
                new TimeRecord("id2", t.plusSeconds(1))
        );
        when(repository.findAll()).thenReturn(records);
        when(timeService.isDatabaseAvailable()).thenReturn(true);

        mvc.perform(get("/times").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.length()").value(2))
                .andExpect(jsonPath("$[0].id").value("id1"))
                .andExpect(jsonPath("$[0].timestamp").value("2025-01-27T12:00:00Z"));
    }

    @Test
    void getTimes_returnsServiceUnavailable_whenDatabaseNotAvailable() throws Exception {
        when(timeService.isDatabaseAvailable()).thenReturn(false);

        mvc.perform(get("/times").accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isServiceUnavailable())
                .andExpect(content().contentType(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.status").value("error"))
                .andExpect(jsonPath("$.code").value("SERVICE_TEMPORARILY_UNAVAILABLE"));
    }
}
