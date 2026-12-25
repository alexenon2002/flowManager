package ru.shim.flowManager;

import io.minio.PutObjectArgs;
import io.minio.BucketExistsArgs;
import io.minio.GetObjectArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import ru.shim.flowManager.dto.ConversionFlowResponse;
import ru.shim.flowManager.exception.EmptyFileException;
import ru.shim.flowManager.outbox.ConversionFlowStore;
import ru.shim.flowManager.service.ConversionFlowService;
import tools.jackson.databind.ObjectMapper;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.event.ConvertedEvent;
import ru.shim.flowManager.repository.ConversionFlowRepository;
import ru.shim.flowManager.repository.OutboxEventRepository;
import ru.shim.flowManager.status.FlowStatus;
import ru.shim.flowManager.status.OutboxStatus;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

@SpringBootTest
@Testcontainers
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class FlowManagerIntegrationTests {

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

    @Container
    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.0"));

    @Container
    static final MinIOContainer MINIO =
            new MinIOContainer(
                    DockerImageName
                            .parse("pgsty/silo:RELEASE.2026-09-16T00-00-00Z")
                            .asCompatibleSubstituteFor("minio/minio"));

    @DynamicPropertySource
    static void props(@NonNull DynamicPropertyRegistry registry) {
        // PostgreSQL
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);

        // MinIO
        registry.add("minio.endpoint", MINIO::getS3URL);
        registry.add("minio.access-key", MINIO::getUserName);
        registry.add("minio.secret-key", MINIO::getPassword);
        registry.add("minio.bucket", () -> "uploads");

        // Kafka
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "flow-manager-test");

        registry.add("app.kafka.topics.to-convert", () -> "to-convert");
        registry.add("app.kafka.topics.converted", () -> "converted");
        registry.add("app.kafka.topics.converted-dlq", () -> "converted.DLT");
    }

    @Autowired
    OutboxEventRepository outboxRepository;

    @Autowired
    ConversionFlowRepository flowRepository;

    @Autowired
    ObjectMapper objectMapper;

    @Autowired
    ConversionFlowStore conversionFlowStore;

    @MockitoSpyBean(name = "kafkaTemplate")
    @SuppressWarnings("rawtypes")
    KafkaTemplate kafkaTemplate;

    @Autowired
    ConversionFlowService conversionFlowService;

    @MockitoSpyBean
    MinioClient minioClient;

    @Autowired
    MockMvc mockMvc;

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @BeforeEach
    void cleanTables() throws Exception {
        outboxRepository.deleteAll();
        flowRepository.deleteAll();

        boolean bucketExists = minioClient.bucketExists(
                BucketExistsArgs.builder()
                        .bucket("uploads")
                        .build());

        if (!bucketExists) {
            minioClient.makeBucket(
                    MakeBucketArgs.builder()
                            .bucket("uploads")
                            .build());
        }
    }

    private String receiveDltMessage(String expectedPayload) {
        Properties properties = new Properties();

        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());

        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (Consumer<String, String> consumer = new KafkaConsumer<>(
                properties,
                new StringDeserializer(),
                new StringDeserializer())) {
            consumer.subscribe(
                    Collections.singletonList("converted.DLT"));
            return await()
                    .atMost(TIMEOUT)
                    .until(
                            () -> {
                                var records = consumer.poll(
                                        Duration.ofMillis(200));
                                for (ConsumerRecord<String, String> record : records) {
                                    if (expectedPayload.equals(record.value())) {
                                        return record.value();
                                    }
                                }
                                return null;
                            },
                            Objects::nonNull);
        }
    }

    private void persistOutboxEvent(
            UUID eventId,
            UUID sagaId,
            String payload,
            Integer attempts,
            OffsetDateTime leaseUntil
    ) {
        OutboxEventEntity entity = new OutboxEventEntity(
                eventId,
                sagaId,
                "TO_CONVERT",
                payload);
        entity.setStatus(OutboxStatus.PENDING);

        if (attempts != null) {
            entity.setAttempts(attempts);
        }
        entity.setLeaseUntil(leaseUntil);
        outboxRepository.save(entity);
    }

    private @NonNull ConversionFlowEntity newFlow(UUID id, FlowStatus status) {
        ConversionFlowEntity flowEntity = new ConversionFlowEntity();
        flowEntity.setId(id);
        flowEntity.setStatus(status);
        flowEntity.setOriginalPath("uploads/" + id + ".pdf");
        return flowEntity;
    }

    private @NonNull ConversionFlowEntity newFlow(
            UUID id,
            String convertedPath
    ) {
        ConversionFlowEntity flow = newFlow(id, FlowStatus.COMPLETED);
        flow.setConvertedPath(convertedPath);
        return flow;
    }

    @SuppressWarnings("unchecked")
    private void sendKafkaMessage(String key, String payload) throws Exception {
        kafkaTemplate.send("converted", key, payload).get(5, TimeUnit.SECONDS);
    }

    private @NonNull OffsetDateTime futureLease() {
        return OffsetDateTime.now().plusMinutes(5);
    }

    private @NonNull OffsetDateTime expiredLease() {
        return OffsetDateTime.now().minusMinutes(1);
    }

    @Test
    void uploadReturnsInternalServerErrorWhenMinioFails() throws Exception {
        doThrow(new RuntimeException("MinIO unavailable"))
                .when(minioClient)
                .putObject(any(PutObjectArgs.class));

        MockMultipartFile file = new MockMultipartFile(
                "file",
                "test.pdf",
                MediaType.APPLICATION_PDF_VALUE,
                "test content".getBytes());

        mockMvc.perform(multipart("/api/files").file(file))
                .andExpect(status().isInternalServerError());

        assertThat(flowRepository.count()).isZero();
        assertThat(outboxRepository.count()).isZero();
    }

    @Test
    void statusEndpointReturnsNotFoundForUnknownFlow() throws Exception {
        UUID unknownId = UUID.randomUUID();
        mockMvc.perform(
                        get("/api/files/{id}/status", unknownId)
                )
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON));
    }

    @Test
    void resultEndpointRejectsFlowThatIsNotCompleted() throws Exception {
        UUID flowId = UUID.randomUUID();
        ConversionFlowEntity flow = newFlow(
                flowId,
                FlowStatus.IN_PROGRESS);
        flowRepository.save(flow);
        mockMvc.perform(
                        get("/api/files/{id}/result", flowId))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON));
    }

    @Test
    void resultEndpointReturnsConvertedFile() throws Exception {
        UUID flowId = UUID.randomUUID();
        String convertedPath =
                "converted/" + flowId + "/result.pdf";
        byte[] expectedContent = "Converted PDF content"
                .getBytes(StandardCharsets.UTF_8);
        ConversionFlowEntity flow = newFlow(
                flowId,
                convertedPath);
        flowRepository.save(flow);
        minioClient.putObject(
                PutObjectArgs.builder()
                        .bucket("uploads")
                        .object(convertedPath)
                        .stream(
                                new ByteArrayInputStream(expectedContent),
                                expectedContent.length,
                                -1
                        )
                        .contentType("application/pdf")
                        .build());
        mockMvc.perform(
                        get("/api/files/{id}/result", flowId))
                .andExpect(status().isOk())
                .andExpect(content().contentType(
                        MediaType.APPLICATION_OCTET_STREAM))
                .andExpect(content().bytes(expectedContent));
    }

    @Test
    void statusEndpointReturnsFlowStatus() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));
        mockMvc.perform(
                        get("/api/files/{id}/status", flowId))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id")
                        .value(flowId.toString()))
                .andExpect(jsonPath("$.status")
                        .value("IN_PROGRESS"));
    }

    @Test
    void uploadEndpointReturnsCreatedAndCreatesFlow() throws Exception {
        String fileName = "test.pdf";
        byte[] fileContent = "PDF content"
                .getBytes(StandardCharsets.UTF_8);
        MockMultipartFile file = new MockMultipartFile(
                "file",
                fileName,
                "application/pdf",
                fileContent);

        var result = mockMvc.perform(
                        multipart("/api/files").file(file))
                .andExpect(status().isCreated())
                .andExpect(content().contentTypeCompatibleWith(
                        MediaType.APPLICATION_JSON))
                .andReturn();

        ConversionFlowResponse response = objectMapper.readValue(
                result.getResponse().getContentAsString(),
                ConversionFlowResponse.class);

        assertThat(response.id()).isNotNull();
        assertThat(response.status()).isEqualTo(FlowStatus.IN_PROGRESS);
        assertThat(response.errorMessage()).isNull();

        ConversionFlowEntity flow = flowRepository
                .findById(response.id())
                .orElseThrow();

        assertThat(flow.getStatus()).isEqualTo(FlowStatus.IN_PROGRESS);
        assertThat(flow.getOriginalPath()).isEqualTo("originals/%s/%s".formatted(response.id(), fileName));

        List<OutboxEventEntity> events = outboxRepository.findAll()
                .stream()
                .filter(event -> response.id().equals(event.getSagaId()))
                .toList();

        assertThat(events).hasSize(1);
        assertThat(events.getFirst().getEventType()).isEqualTo("TO_CONVERT");
    }


    @Test
    void uploadRejectsEmptyFile() {

        MockMultipartFile emptyFile = new MockMultipartFile(
                "file",
                "empty.pdf",
                "application/pdf",
                new byte[0]);

        assertThatThrownBy(() -> conversionFlowService.upload(emptyFile))
                .isInstanceOf(EmptyFileException.class);
        assertThat(flowRepository.findAll()).isEmpty();
        assertThat(outboxRepository.findAll()).isEmpty();
    }

    @Test
    void uploadFileStoresObjectInMinioAndCreatesFlowWithOutboxEvent()
            throws Exception {

        String fileName = "integration-test.pdf";

        byte[] fileContent = "Test PDF content for MinIO integration"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);

        MockMultipartFile file = new MockMultipartFile(
                "file",
                fileName,
                "application/pdf",
                fileContent);

        ConversionFlowResponse response = conversionFlowService.upload(file);

        UUID flowId = response.id();

        String expectedObjectKey =
                "originals/%s/%s".formatted(flowId, fileName);

        assertThat(response.id()).isNotNull();
        assertThat(response.status()).isEqualTo(FlowStatus.IN_PROGRESS);
        assertThat(response.errorMessage()).isNull();

        ConversionFlowEntity flow = flowRepository
                .findById(flowId)
                .orElseThrow();

        assertThat(flow.getStatus())
                .isEqualTo(FlowStatus.IN_PROGRESS);
        assertThat(flow.getOriginalPath())
                .isEqualTo(expectedObjectKey);

        try (var stream = minioClient.getObject(
                GetObjectArgs.builder()
                        .bucket("uploads")
                        .object(expectedObjectKey)
                        .build())) {
            byte[] storedContent = stream.readAllBytes();

            assertThat(storedContent)
                    .isEqualTo(fileContent);
        }

        List<OutboxEventEntity> events = outboxRepository.findAll()
                .stream()
                .filter(event -> flowId.equals(event.getSagaId()))
                .toList();

        assertThat(events).hasSize(1);

        OutboxEventEntity event = events.getFirst();

        assertThat(event.getEventType())
                .isEqualTo("TO_CONVERT");

        assertThat(event.getPayload())
                .contains(flowId.toString())
                .contains(expectedObjectKey)
                .contains("uploads");
    }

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
        properties.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                KAFKA.getBootstrapServers());
        properties.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "outbox-test-" + UUID.randomUUID());
        properties.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest");

        try (Consumer<String, String> consumer = new KafkaConsumer<>(
                properties,
                new StringDeserializer(),
                new StringDeserializer()
        )) {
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
                            Objects::nonNull
                    );

            assertThat(record).isNotNull();
            assertThat(record.key()).isEqualTo(flowId.toString());
            assertThat(record.value()).isEqualTo(payload);
        }
    }

    @Test
    void eventWithMaxAttemptsIsMarkedFailed() {
        UUID flowId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        persistOutboxEvent(eventId, flowId, "{}", 5, expiredLease());

        await().atMost(TIMEOUT).untilAsserted(() -> {
            OutboxEventEntity e = outboxRepository.findById(eventId).orElseThrow();
            assertThat(e.getStatus()).isEqualTo(OutboxStatus.FAILED);
        });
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
    void successConvertedEventCompletesFlow() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(), UUID.randomUUID(), flowId,
                new ConvertedEvent.Source("uploads", "results/" + flowId + ".pdf"),
                null, ConvertedEvent.STATUS_SUCCESS);

        sendKafkaMessage(
                flowId.toString(),
                objectMapper.writeValueAsString(event));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            ConversionFlowEntity f = flowRepository.findById(flowId).orElseThrow();
            assertThat(f.getStatus()).isEqualTo(FlowStatus.COMPLETED);
            assertThat(f.getConvertedPath()).isEqualTo("results/" + flowId + ".pdf");
        });
    }

    @Test
    void failedConvertedEventFailsFlowWithMessage() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(), UUID.randomUUID(), flowId, null,
                new ConvertedEvent.ErrorInfo("UNSUPPORTED_FILE_TYPE", "Неподдерживаемый формат"),
                "FAILED");

        sendKafkaMessage(
                flowId.toString(),
                objectMapper.writeValueAsString(event));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            ConversionFlowEntity flowEntity = flowRepository.findById(flowId).orElseThrow();
            assertThat(flowEntity.getStatus()).isEqualTo(FlowStatus.FAILED);
            assertThat(flowEntity.getErrorMessage())
                    .isEqualTo("UNSUPPORTED_FILE_TYPE: Неподдерживаемый формат");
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

        sendKafkaMessage(
                flowId.toString(),
                objectMapper.writeValueAsString(late));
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

        ConversionFlowEntity flow = newFlow(
                flowId,
                FlowStatus.IN_PROGRESS);

        OutboxEventEntity event = new OutboxEventEntity(
                eventId,
                flowId,
                null,
                "{}");

        assertThatThrownBy(() ->
                conversionFlowStore.saveFlowWithEvent(flow, event)).isInstanceOf(RuntimeException.class);

        assertThat(flowRepository.findById(flowId)).isEmpty();
        assertThat(outboxRepository.findById(eventId)).isEmpty();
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

        persistOutboxEvent(
                eventId,
                flowId,
                payload,
                0,
                null);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            OutboxEventEntity event = outboxRepository
                    .findById(eventId)
                    .orElseThrow();

            assertThat(event.getStatus())
                    .isEqualTo(OutboxStatus.PENDING);
            assertThat(event.getAttempts())
                    .isEqualTo(1);
            assertThat(event.getLeaseUntil())
                    .isAfter(OffsetDateTime.now());
            assertThat(event.getLeaseUntil())
                    .isBefore(OffsetDateTime.now().plusSeconds(4));
            assertThat(event.getPublishedAt()).isNull();
        });

        assertThat(outboxRepository.findPendingBatch(20, 5))
                .extracting(OutboxEventEntity::getId)
                .doesNotContain(eventId);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            OutboxEventEntity event = outboxRepository
                    .findById(eventId)
                    .orElseThrow();

            assertThat(event.getStatus())
                    .isEqualTo(OutboxStatus.PUBLISHED);
            assertThat(event.getAttempts())
                    .isEqualTo(1);
            assertThat(event.getPublishedAt()).isNotNull();
        });
        assertThat(sendAttempts.get()).isEqualTo(2);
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
                OutboxEventEntity event = outboxRepository
                        .findById(eventId)
                        .orElseThrow();

                assertThat(event.getAttempts()).isEqualTo(currentAttempt);
                assertThat(event.getPublishedAt()).isNull();
                assertThat(event.getStatus()).isEqualTo(
                        currentAttempt == 5
                                ? OutboxStatus.FAILED
                                : OutboxStatus.PENDING);

                if (currentAttempt < 5) {
                    assertThat(event.getLeaseUntil())
                            .isAfter(OffsetDateTime.now());
                }
            });

            if (expectedAttempt < 5) {
                OutboxEventEntity event = outboxRepository
                        .findById(eventId)
                        .orElseThrow();

                event.setLeaseUntil(expiredLease());
                outboxRepository.saveAndFlush(event);
            }
        }
        assertThat(sendAttempts.get()).isEqualTo(5);
    }

    @Test
    void malformedJsonIsForwardedToDlt() throws Exception {
        String malformedPayload = "invalid-json-" + UUID.randomUUID();

        sendKafkaMessage(
                "malformed-" + UUID.randomUUID(),
                malformedPayload);

        assertThat(receiveDltMessage(malformedPayload))
                .isEqualTo(malformedPayload);
    }

    @Test
    void eventWithoutSagaIdIsForwardedToDlt() throws Exception {
        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                new ConvertedEvent.Source(
                        "uploads",
                        "results/test.pdf"),
                null,
                ConvertedEvent.STATUS_SUCCESS);

        String payload = objectMapper.writeValueAsString(event);

        sendKafkaMessage(
                "missing-saga-" + UUID.randomUUID(),
                objectMapper.writeValueAsString(event));

        assertThat(receiveDltMessage(payload))
                .isEqualTo(payload);
    }

    @Test
    void successEventWithoutResultKeyIsForwardedToDlt() throws Exception {
        UUID flowId = UUID.randomUUID();

        flowRepository.save(
                newFlow(flowId, FlowStatus.IN_PROGRESS));

        ConvertedEvent event = new ConvertedEvent(
                UUID.randomUUID(),
                UUID.randomUUID(),
                flowId,
                new ConvertedEvent.Source("uploads", " "),
                null,
                ConvertedEvent.STATUS_SUCCESS);
        String payload = objectMapper.writeValueAsString(event);

        sendKafkaMessage(
                flowId.toString(),
                objectMapper.writeValueAsString(event));

        assertThat(receiveDltMessage(payload))
                .isEqualTo(payload);
    }
}
