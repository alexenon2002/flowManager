package ru.shim.flowManager.kafka;

import jakarta.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.shim.flowManager.event.ConvertedEvent;
import ru.shim.flowManager.exception.MalformedEventException;
import ru.shim.flowManager.repository.ConversionFlowRepository;
import ru.shim.flowManager.status.FlowStatus;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class ConversionResultConsumer {

    private final ConversionFlowRepository conversionFlowRepository;
    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicsProperties topicsProperties;

    private FlowStatus mapStatus(String status) {
        return ConvertedEvent.STATUS_SUCCESS.equals(status) ? FlowStatus.COMPLETED : FlowStatus.FAILED;
    }

    private @Nullable String extractResultPath(ConvertedEvent event, FlowStatus status) {
        if (status != FlowStatus.COMPLETED) {
            return null;
        }
        if (event.result() == null || event.result().key() == null || event.result().key().isBlank()) {
            throw new MalformedEventException("SUCCESS-событие без result.key: " + event);
        }
        return event.result().key();
    }

    private void sendToDlt(String message) {
        kafkaTemplate.send(topicsProperties.convertedDlq(), message)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Не удалось отправить сообщение в DLT: {}", message, ex);
                    }
                });
    }

    @KafkaListener(topics = "${app.kafka.topics.converted}")
    public void onConverted(String message) {
        ConvertedEvent event;
        try {
            event = objectMapper.readValue(message, ConvertedEvent.class);
        } catch (JacksonException e) {
            log.error("Битое сообщение ушло в DLT: {}", message, e);
            sendToDlt(message);
            return;
        }

        if (event.sagaId() == null) {
            log.error("Сообщение без sagaId ушло в DLT: {}", message);
            sendToDlt(message);
            return;
        }
        UUID flowId = event.sagaId();

        FlowStatus newStatus = mapStatus(event.status());
        String convertedPath = extractResultPath(event, newStatus);

        if (newStatus == FlowStatus.FAILED && event.error() != null) {
            log.warn("Конвертация не удалась: flowId={}, код={}, причина={}",
                    flowId, event.error().code(), event.error().message());
        }

        conversionFlowRepository.findById(flowId)
                .ifPresentOrElse(conversionFlow -> {
                    if (FlowStatus.COMPLETED.equals(conversionFlow.getStatus())) {
                        log.warn("Дубликат события для flowId={}: конвертация уже завершена, пропускаем", flowId);
                        return;
                    }
                    conversionFlow.setStatus(newStatus);
                    if (newStatus == FlowStatus.COMPLETED) {
                        conversionFlow.setConvertedPath(convertedPath);
                    } else if (event.error() != null) {
                        conversionFlow.setErrorMessage(
                                event.error().code() + ": " + event.error().message());
                    }
                    conversionFlowRepository.save(conversionFlow);
                    log.info("Статус обновлён: flowId={}, status={}", flowId, newStatus);
                }, () -> log.warn("Флоу не найден: flowId={}", flowId));
    }
}
