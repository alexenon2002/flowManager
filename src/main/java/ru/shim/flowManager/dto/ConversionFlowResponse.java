package ru.shim.flowManager.dto;

import ru.shim.flowManager.status.FlowStatus;

import java.util.UUID;

public record ConversionFlowResponse(UUID id, FlowStatus status, String errorMessage) {
}
