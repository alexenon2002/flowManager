package ru.shim.flowManager.event;

import java.util.UUID;

public record ConvertedEvent(
        UUID resultEventId,
        UUID requestEventId,
        UUID sagaId,
        Source result,
        ErrorInfo error,
        String status) {

    public static final String STATUS_SUCCESS = "SUCCESS";

    public record Source(String bucket, String key) {}

    public record ErrorInfo(String code, String message) {}
}
