package ru.shim.flowManager.exception;

import java.util.UUID;

public class ConversionNotCompletedException extends FlowManagerException {
    public ConversionNotCompletedException(UUID id, String status) {
        super("Конвертация не завершена: id=%s, текущий статус=%s".formatted(id, status));
    }
}
