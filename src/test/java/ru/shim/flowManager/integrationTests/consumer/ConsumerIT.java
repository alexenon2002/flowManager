package ru.shim.flowManager.integrationTests.consumer;


import org.junit.jupiter.api.Test;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.event.ConvertedEvent;
import ru.shim.flowManager.integrationTests.AbstractBaseFlowManagerIT;
import ru.shim.flowManager.status.FlowStatus;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class ConsumerIT extends AbstractBaseFlowManagerIT {

    @Test
    void successConvertedEventCompletesFlow() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(), UUID.randomUUID(), flowId,
                new ConvertedEvent.Source("uploads", "results/" + flowId + ".pdf"),
                null, ConvertedEvent.STATUS_SUCCESS);

        sendKafkaMessage(flowId.toString(), objectMapper.writeValueAsString(event));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            ConversionFlowEntity f = flowRepository.findById(flowId).orElseThrow();
            assertThat(f.getStatus()).isEqualTo(FlowStatus.COMPLETED);
            assertThat(f.getConvertedPath()).isEqualTo("results/" + flowId + ".pdf");
        });
    }

    @Test
    void lateSuccessEventDoesNotOverwriteCompletedFlow() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, "results/original.pdf"));

        ConvertedEvent late = new ConvertedEvent(
                UUID.randomUUID(), UUID.randomUUID(), flowId,
                new ConvertedEvent.Source("uploads", "results/late.pdf"),
                null, ConvertedEvent.STATUS_SUCCESS);

        sendKafkaMessage(flowId.toString(), objectMapper.writeValueAsString(late));

        await()
                .during(Duration.ofSeconds(5))
                .atMost(TIMEOUT)
                .untilAsserted(() ->
                        assertThat(flowRepository.findById(flowId)
                                .orElseThrow()
                                .getConvertedPath())
                                .isEqualTo("results/original.pdf"));
    }

    @Test
    void saveFlowWithEventRollsBackFlowWhenOutboxSaveFails() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        ConversionFlowEntity flow = newFlow(flowId, FlowStatus.IN_PROGRESS);
        OutboxEventEntity event = new OutboxEventEntity(eventId, flowId, null, "{}");

        assertThatThrownBy(() ->
                conversionFlowStore.saveFlowWithEvent(flow, event))
                .isInstanceOf(RuntimeException.class);

        assertThat(flowRepository.findById(flowId)).isEmpty();
        assertThat(outboxRepository.findById(eventId)).isEmpty();
    }

    @Test
    void failedConvertedEventFailsFlowWithMessage() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(), UUID.randomUUID(), flowId, null,
                new ConvertedEvent.ErrorInfo("UNSUPPORTED_FILE_TYPE", "Неподдерживаемый формат"),
                "FAILED");

        sendKafkaMessage(flowId.toString(), objectMapper.writeValueAsString(event));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            ConversionFlowEntity flowEntity = flowRepository.findById(flowId).orElseThrow();
            assertThat(flowEntity.getStatus()).isEqualTo(FlowStatus.FAILED);
            assertThat(flowEntity.getErrorMessage())
                    .isEqualTo("UNSUPPORTED_FILE_TYPE: Неподдерживаемый формат");
        });
    }

    @Test
    void malformedJsonIsForwardedToDlt() throws Exception {
        String malformedPayload = "invalid-json-" + UUID.randomUUID();

        sendKafkaMessage("malformed-" + UUID.randomUUID(), malformedPayload);

        assertThat(receiveDltMessage(malformedPayload))
                .isEqualTo(malformedPayload);
    }

    @Test
    void eventWithoutSagaIdIsForwardedToDlt() throws Exception {
        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                new ConvertedEvent.Source("uploads", "results/test.pdf"),
                null,
                ConvertedEvent.STATUS_SUCCESS);

        String payload = objectMapper.writeValueAsString(event);

        sendKafkaMessage("missing-saga-" + UUID.randomUUID(), payload);

        assertThat(receiveDltMessage(payload))
                .isEqualTo(payload);
    }

    @Test
    void successEventWithoutResultKeyIsForwardedToDlt() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                flowId,
                new ConvertedEvent.Source("uploads", " "),
                null,
                ConvertedEvent.STATUS_SUCCESS);

        String payload = objectMapper.writeValueAsString(event);

        sendKafkaMessage(flowId.toString(), payload);

        assertThat(receiveDltMessage(payload))
                .isEqualTo(payload);
    }
}

