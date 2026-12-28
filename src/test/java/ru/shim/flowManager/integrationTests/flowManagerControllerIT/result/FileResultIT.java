package ru.shim.flowManager.integrationTests.flowManagerControllerIT.result;

import io.minio.PutObjectArgs;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.integrationTests.AbstractBaseFlowManagerIT;
import ru.shim.flowManager.status.FlowStatus;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class FileResultIT extends AbstractBaseFlowManagerIT {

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
                                new ByteArrayInputStream(expectedContent), expectedContent.length,
                                -1
                        ).contentType("application/pdf")
                        .build());
        mockMvc.perform(
                        get("/api/files/{id}/result", flowId))
                .andExpect(status().isOk())
                .andExpect(content().contentType(
                        MediaType.APPLICATION_OCTET_STREAM))
                .andExpect(content().bytes(expectedContent));
    }

    @Test
    void resultEndpointRejectsFlowThatIsNotCompleted() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, FlowStatus.IN_PROGRESS));

        mockMvc.perform(get("/api/files/{id}/result", flowId))
                .andExpect(status().isConflict())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON));
    }
}
