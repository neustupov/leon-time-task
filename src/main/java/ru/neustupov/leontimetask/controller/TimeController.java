package ru.neustupov.leontimetask.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.neustupov.leontimetask.model.dto.ErrorResponse;
import ru.neustupov.leontimetask.repository.TimeRepository;
import ru.neustupov.leontimetask.service.TimeService;

@RestController
public class TimeController {

    private final TimeRepository repository;
    private final TimeService timeService;

    public TimeController(TimeRepository repository, TimeService timeService) {
        this.repository = repository;
        this.timeService = timeService;
    }

    @GetMapping("/times")
    public ResponseEntity<?> getTimes() {
        if (!timeService.isDatabaseAvailable()) {
            ErrorResponse error = new ErrorResponse(
                    "error",
                    "SERVICE_TEMPORARILY_UNAVAILABLE",
                    "База данных временно недоступна. Попробуйте позже.",
                    "Сервис работает в режиме буферизации."
            );
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header("Cache-Control", "no-cache")
                    .body(error);
        }
        return ResponseEntity.ok(repository.findAll());
    }
}
