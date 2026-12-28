package ru.shim.flowManager.integrationTests.flowManagerControllerIT.upload;

import io.minio.GetObjectArgs;
import io.minio.PutObjectArgs;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import ru.shim.flowManager.dto.ConversionFlowResponse;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.exception.EmptyFileException;
import ru.shim.flowManager.integrationTests.AbstractBaseFlowManagerIT;
import ru.shim.flowManager.status.FlowStatus;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class UploadFileIT extends AbstractBaseFlowManagerIT {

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
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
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
    }

    @Test
    void uploadFileStoresObjectInMinioAndCreatesFlowWithOutboxEvent()
            throws Exception {

        String fileName = "integration-test.pdf";
        byte[] fileContent = "PDF content"
                .getBytes(StandardCharsets.UTF_8);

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
}
