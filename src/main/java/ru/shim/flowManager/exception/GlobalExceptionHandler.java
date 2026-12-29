package ru.shim.flowManager.exception;

import org.jspecify.annotations.NonNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.multipart.MaxUploadSizeExceededException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    public ResponseEntity<ApiErrorResponse> handleTooLarge(MaxUploadSizeExceededException e) {
        return build(HttpStatus.CONTENT_TOO_LARGE, "Файл превышает допустимый размер (лимит: 10 МБ)");
    }

    @ExceptionHandler(EmptyFileException.class)
    public ResponseEntity<ApiErrorResponse> handleEmptyFile(@NonNull EmptyFileException e) {
        return build(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(FlowNotFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleNotFound(@NonNull FlowNotFoundException e) {
        return build(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(ConversionNotCompletedException.class)
    public ResponseEntity<ApiErrorResponse> handleNotCompleted(@NonNull ConversionNotCompletedException e) {
        return build(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(FlowManagerException.class)
    public ResponseEntity<ApiErrorResponse> handleFlowManager(@NonNull FlowManagerException e) {
        return build(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
    }

    private @NonNull ResponseEntity<ApiErrorResponse> build(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(ApiErrorResponse.of(status, message));
    }
}
