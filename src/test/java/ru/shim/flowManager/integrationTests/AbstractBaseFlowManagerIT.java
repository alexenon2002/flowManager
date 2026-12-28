package ru.shim.flowManager.integrationTests;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.MinIOContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.outbox.ConversionFlowStore;
import ru.shim.flowManager.repository.ConversionFlowRepository;
import ru.shim.flowManager.repository.OutboxEventRepository;
import ru.shim.flowManager.service.ConversionFlowService;
import ru.shim.flowManager.status.FlowStatus;
import ru.shim.flowManager.status.OutboxStatus;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;


@SpringBootTest
@AutoConfigureMockMvc
public abstract class AbstractBaseFlowManagerIT {

    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

    static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.0"));

    protected static String kafkaBootstrapServers() {
        return KAFKA.getBootstrapServers();
    }

    static final MinIOContainer MINIO =
            new MinIOContainer(
                    DockerImageName
                            .parse("pgsty/silo:RELEASE.2026-09-16T00-00-00Z")
                            .asCompatibleSubstituteFor("minio/minio"));

    static {
        Startables.deepStart(POSTGRES, KAFKA, MINIO).join();
    }

    @DynamicPropertySource
    static void props(@NonNull DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);

        registry.add("minio.endpoint", MINIO::getS3URL);
        registry.add("minio.access-key", MINIO::getUserName);
        registry.add("minio.secret-key", MINIO::getPassword);
        registry.add("minio.bucket", () -> "uploads");

        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "flow-manager-test");

        registry.add("app.kafka.topics.to-convert", () -> "to-convert");
        registry.add("app.kafka.topics.converted", () -> "converted");
        registry.add("app.kafka.topics.converted-dlq", () -> "converted.DLT");
    }

    @Autowired
    protected OutboxEventRepository outboxRepository;

    @Autowired
    protected ConversionFlowRepository flowRepository;

    @Autowired
    protected ObjectMapper objectMapper;

    @Autowired
    protected ConversionFlowStore conversionFlowStore;

    @Autowired
    protected ConversionFlowService conversionFlowService;

    @Autowired
    protected MockMvc mockMvc;

    @MockitoSpyBean(name = "kafkaTemplate")
    @SuppressWarnings("rawtypes")
    protected KafkaTemplate kafkaTemplate;

    @MockitoSpyBean
    protected MinioClient minioClient;

    protected static final Duration TIMEOUT = Duration.ofSeconds(10);

    @BeforeEach
    protected void cleanTables() throws Exception {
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


    protected String receiveDltMessage(String expectedPayload) {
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

    protected void persistOutboxEvent(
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

    protected @NonNull ConversionFlowEntity newFlow(UUID id, FlowStatus status) {
        ConversionFlowEntity flowEntity = new ConversionFlowEntity();
        flowEntity.setId(id);
        flowEntity.setStatus(status);
        flowEntity.setOriginalPath("uploads/" + id + ".pdf");
        return flowEntity;
    }

    protected @NonNull ConversionFlowEntity newFlow(UUID id, String convertedPath) {
        ConversionFlowEntity flow = newFlow(id, FlowStatus.COMPLETED);
        flow.setConvertedPath(convertedPath);
        return flow;
    }

    @SuppressWarnings("unchecked")
    protected void sendKafkaMessage(String key, String payload) throws Exception {
        kafkaTemplate.send("converted", key, payload).get(5, TimeUnit.SECONDS);
    }


    protected @NonNull OffsetDateTime futureLease() {
        return OffsetDateTime.now().plusMinutes(5);
    }

    protected @NonNull OffsetDateTime expiredLease() {
        return OffsetDateTime.now().minusMinutes(1);
    }

}
