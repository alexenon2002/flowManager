package ru.shim.flowManager.exception;

import java.util.UUID;

public class FlowNotFoundException extends FlowManagerException {
    public FlowNotFoundException(UUID id) {
        super("Задача конвертации не найдена: " + id);
    }
}
