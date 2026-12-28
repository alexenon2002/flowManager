package ru.shim.flowManager.integrationTests.flowManagerControllerIT.status;


import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import ru.shim.flowManager.integrationTests.AbstractBaseFlowManagerIT;

import java.util.UUID;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class FileStatusIT extends AbstractBaseFlowManagerIT {

    @Test
    void statusEndpointReturnsFlowStatus() throws Exception {
        UUID flowId = UUID.randomUUID();
        flowRepository.save(newFlow(flowId, ru.shim.flowManager.status.FlowStatus.IN_PROGRESS));

        mockMvc.perform(get("/api/files/{id}/status", flowId))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(flowId.toString()))
                .andExpect(jsonPath("$.status").value("IN_PROGRESS"));
    }

    @Test
    void statusEndpointReturnsNotFoundForUnknownFlow() throws Exception {
        mockMvc.perform(get("/api/files/{id}/status", UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON));
    }
}
