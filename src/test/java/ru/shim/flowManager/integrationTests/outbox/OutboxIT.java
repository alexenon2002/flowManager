package ru.shim.flowManager.integrationTests.outbox;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.integrationTests.AbstractBaseFlowManagerIT;
import ru.shim.flowManager.status.OutboxStatus;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;

class OutboxIT extends AbstractBaseFlowManagerIT {

    @Test
    void pendingOutboxEventGetsPublishedAndMarked() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        String payload = "{\"flowId\":\"" + flowId + "\"}";

        persistOutboxEvent(eventId, flowId, payload, null, null);

        await()
                .atMost(TIMEOUT)
                .untilAsserted(() -> {
                    OutboxEventEntity e = outboxRepository
                            .findById(eventId)
                            .orElseThrow();

                    assertThat(e.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
                    assertThat(e.getPublishedAt()).isNotNull();
                });

        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (var consumer = new KafkaConsumer<String, String>(
                properties,
                new StringDeserializer(),
                new StringDeserializer())) {
            consumer.subscribe(Collections.singletonList("to-convert"));

            ConsumerRecord<String, String> record = await()
                    .atMost(TIMEOUT)
                    .until(
                            () -> {
                                var records = consumer.poll(Duration.ofMillis(200));
                                if (records.isEmpty()) {
                                    return null;
                                }
                                for (ConsumerRecord<String, String> received : records) {
                                    if (flowId.toString().equals(received.key())) {
                                        return received;
                                    }
                                }
                                return null;
                            },
                            java.util.Objects::nonNull
                    );

            assertThat(record).isNotNull();
            assertThat(record.key()).isEqualTo(flowId.toString());
            assertThat(record.value()).isEqualTo(payload);
        }
    }

    @Test
    void findPendingBatchSkipsLeasedEvents() {
        UUID leasedId = UUID.randomUUID();
        UUID freeId = UUID.randomUUID();

        persistOutboxEvent(leasedId, UUID.randomUUID(), "{}", 0, futureLease());
        persistOutboxEvent(freeId, UUID.randomUUID(), "{}", 0, null);

        List<OutboxEventEntity> batch = outboxRepository.findPendingBatch(10, 5);

        assertThat(batch)
                .extracting(OutboxEventEntity::getId)
                .contains(freeId)
                .doesNotContain(leasedId);
    }

    @Test
    @SuppressWarnings("unchecked")
    void outboxRetriesAfterPublishFailureAndMarksEventPublished() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        String payload = "{\"flowId\":\"" + flowId + "\"}";

        AtomicInteger sendAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            int attempt = sendAttempts.incrementAndGet();
            if (attempt == 1) {
                return CompletableFuture.failedFuture(
                        new RuntimeException("Сбой Kafka"));
            }
            return invocation.callRealMethod();
        }).when(kafkaTemplate).send(
                eq("to-convert"),
                eq(flowId.toString()),
                eq(payload));

        persistOutboxEvent(eventId, flowId, payload, 0, null);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var event = outboxRepository.findById(eventId).orElseThrow();

            assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(event.getAttempts()).isEqualTo(1);
            assertThat(event.getLeaseUntil()).isAfter(OffsetDateTime.now());
            assertThat(event.getLeaseUntil()).isBefore(OffsetDateTime.now().plusSeconds(4));
            assertThat(event.getPublishedAt()).isNull();
        });

        assertThat(outboxRepository.findPendingBatch(20, 5))
                .extracting(ru.shim.flowManager.entity.OutboxEventEntity::getId)
                .doesNotContain(eventId);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            var event = outboxRepository.findById(eventId).orElseThrow();

            assertThat(event.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
            assertThat(event.getAttempts()).isEqualTo(1);
            assertThat(event.getPublishedAt()).isNotNull();
        });
        assertThat(sendAttempts.get()).isEqualTo(2);
    }

    @Test
    void eventWithMaxAttemptsIsMarkedFailed() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        persistOutboxEvent(eventId, flowId, "{}", 5, expiredLease());

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var e = outboxRepository.findById(eventId).orElseThrow();
            assertThat(e.getStatus()).isEqualTo(OutboxStatus.FAILED);
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void outboxEventIsMarkedFailedAfterFivePublishFailures() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        String payload = "{\"flowId\":\"" + flowId + "\"}";
        AtomicInteger sendAttempts = new AtomicInteger();
        doAnswer(invocation -> {
            sendAttempts.incrementAndGet();

            return CompletableFuture.failedFuture(
                    new RuntimeException("Сбой Kafka"));
        }).when(kafkaTemplate).send(
                eq("to-convert"),
                eq(flowId.toString()),
                eq(payload));

        persistOutboxEvent(
                eventId,
                flowId,
                payload,
                0,
                null);

        for (int expectedAttempt = 1; expectedAttempt <= 5; expectedAttempt++) {
            int currentAttempt = expectedAttempt;

            await().atMost(TIMEOUT).untilAsserted(() -> {
                var event = outboxRepository.findById(eventId).orElseThrow();

                assertThat(event.getAttempts()).isEqualTo(currentAttempt);
                assertThat(event.getPublishedAt()).isNull();
                assertThat(event.getStatus()).isEqualTo(
                        currentAttempt == 5
                                ? OutboxStatus.FAILED
                                : OutboxStatus.PENDING);

                if (currentAttempt < 5) {
                    assertThat(event.getLeaseUntil())
                            .isAfter(java.time.OffsetDateTime.now());
                }
            });

            if (expectedAttempt < 5) {
                var event = outboxRepository.findById(eventId).orElseThrow();

                event.setLeaseUntil(expiredLease());
                outboxRepository.saveAndFlush(event);
            }
        }
        assertThat(sendAttempts.get()).isEqualTo(5);
    }
}

