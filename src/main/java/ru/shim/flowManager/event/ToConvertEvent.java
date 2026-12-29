package ru.shim.flowManager.event;

import java.util.UUID;

public record ToConvertEvent(UUID eventId,
                             UUID sagaId,
                             Source source) {

    public record Source(String bucket,String key){}
}
