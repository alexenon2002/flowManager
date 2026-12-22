package ru.shim.flowManager.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.kafka.KafkaTopicsProperties;
import ru.shim.flowManager.repository.OutboxEventRepository;
import ru.shim.flowManager.status.OutboxStatus;

import java.time.Duration;
import java.time.OffsetDateTime;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxWorker {

    private static final int BATCH_SIZE = 20;
    private static final int MAX_ATTEMPTS = 5;
    private static final long BASE_DELAY_MS = 2000;
    private static final long MAX_DELAY_MS = 60_000;

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicsProperties topicsProperties;

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:500}")
    public void publishPending() {
        for (OutboxEventEntity event : outboxRepository.findPendingBatch(BATCH_SIZE, MAX_ATTEMPTS)) {
            try {
                kafkaTemplate.send(topicsProperties.toConvert(),
                                event.getSagaId().toString(), event.getPayload())
                        .whenComplete((result, ex) -> {
                            if (ex != null) {
                                recordFailure(event, ex);
                                return;
                            }
                            try {
                                outboxRepository.markPublished(event.getId(), OutboxStatus.PUBLISHED, OffsetDateTime.now());
                                log.info("Событие опубликовано: eventId={}, sagaId={}",
                                        event.getId(), event.getSagaId());
                            } catch (Exception callbackError) {
                                log.error("Не удалось пометить событие PUBLISHED: eventId={}",
                                        event.getId(), callbackError);
                            }
                        });
            } catch (Exception e) {
                recordFailure(event, e);
                break;
            }
        }
        int failed = outboxRepository.failExhausted(
                OutboxStatus.FAILED, OutboxStatus.PENDING, MAX_ATTEMPTS);
        if (failed > 0) {
            log.error("События исчерпали {} попыток и помечены FAILED: count={}", MAX_ATTEMPTS, failed);
        }
    }

    private void recordFailure(@NonNull OutboxEventEntity event, Throwable cause) {
        int attempt = event.getAttempts() + 1;
        OffsetDateTime nextAttemptAt = OffsetDateTime.now().plus(Duration.ofMillis(backoffMs(attempt)));
        outboxRepository.recordFailure(event.getId(), nextAttemptAt);
        log.error("Событие не опубликовано: eventId={}, попытка {}/{}, следующая через {} мс",
                event.getId(), attempt, MAX_ATTEMPTS, backoffMs(attempt), cause);
    }

    private long backoffMs(int attempt) {
        long delay = BASE_DELAY_MS << Math.min(attempt - 1, 5);
        return Math.min(delay, MAX_DELAY_MS);
    }
}

