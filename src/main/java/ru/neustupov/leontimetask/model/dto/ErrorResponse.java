package ru.neustupov.leontimetask.model.dto;

public record ErrorResponse(
        String status,
        String code,
        String message,
        String details
) {
}
