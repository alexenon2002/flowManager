package ru.shim.flowManager.exception;

import org.jspecify.annotations.NonNull;
import org.springframework.http.HttpStatus;

import java.time.Instant;

public record ApiErrorResponse(int status, String message, Instant timestamp) {

    public static ApiErrorResponse of(@NonNull HttpStatus httpStatus, String message) {
        return new ApiErrorResponse(httpStatus.value(), message, Instant.now());
    }
}
