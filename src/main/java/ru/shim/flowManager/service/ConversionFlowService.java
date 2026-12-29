package ru.shim.flowManager.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;
import ru.shim.flowManager.dto.ConversionFlowResponse;
import ru.shim.flowManager.event.ToConvertEvent;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.exception.*;
import ru.shim.flowManager.outbox.ConversionFlowStore;
import ru.shim.flowManager.mapper.ConversionFlowMapper;
import ru.shim.flowManager.repository.ConversionFlowRepository;
import ru.shim.flowManager.status.FlowStatus;
import ru.shim.flowManager.storage.MinioProperties;
import ru.shim.flowManager.storage.MinioStorage;
import tools.jackson.databind.ObjectMapper;

import java.io.InputStream;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class ConversionFlowService {

    private static final FlowStatus STATUS_IN_PROGRESS = FlowStatus.IN_PROGRESS;
    private static final FlowStatus STATUS_COMPLETED = FlowStatus.COMPLETED;

    private final ConversionFlowRepository flowRepository;
    private final MinioStorage minioStorage;
    private final ConversionFlowMapper mapper;
    private final MinioProperties minioProperties;
    private final ObjectMapper objectMapper;
    private final ConversionFlowStore flowStore;

    public ConversionFlowResponse upload(MultipartFile file) {
        if (file == null || file.isEmpty()) {
            throw new EmptyFileException("Файл не передан или пуст");
        }

        UUID flowId = UUID.randomUUID();
        String objectKey = "originals/%s/%s".formatted(flowId, file.getOriginalFilename());

        String path = minioStorage.upload(file, objectKey);

        ConversionFlowEntity flow = new ConversionFlowEntity();
        flow.setId(flowId);
        flow.setStatus(STATUS_IN_PROGRESS);
        flow.setOriginalPath(path);

        UUID eventId = UUID.randomUUID();
        String payload = objectMapper.writeValueAsString(new ToConvertEvent(
                eventId, flowId,
                new ToConvertEvent.Source(minioProperties.getBucket(), objectKey)));

        flowStore.saveFlowWithEvent(flow, new OutboxEventEntity(
                eventId, flowId, "TO_CONVERT", payload));

        log.info("Файл загружен: flowId={}, objectKey={}, fileName={}, size={} байт; событие в outbox: eventId={}",
                flowId, objectKey, file.getOriginalFilename(), file.getSize(), eventId);
        return mapper.toDto(flow);
    }


    @Transactional(readOnly = true)
    public ConversionFlowResponse getStatus(UUID id) {
        ConversionFlowEntity flow = flowRepository.findById(id)
                .orElseThrow(() -> new FlowNotFoundException(id));
        return mapper.toDto(flow);
    }

    @Transactional(readOnly = true)
    public byte[] getResult(UUID id) {
        ConversionFlowEntity flow = findFlow(id);
        if (!STATUS_COMPLETED.equals(flow.getStatus())) {
            throw new ConversionNotCompletedException(id, flow.getStatus().name());
        }
        return readFile(flow.getConvertedPath());
    }

    private @NonNull ConversionFlowEntity findFlow(UUID id) {
        return flowRepository.findById(id)
                .orElseThrow(() -> new FlowNotFoundException(id));
    }

    private byte @NonNull [] readFile(String objectKey) {
        try (InputStream stream = minioStorage.download(objectKey)) {
            return stream.readAllBytes();
        } catch (FlowManagerException e) {
            throw e;
        } catch (Exception e) {
            throw new StorageException("Не удалось прочитать файл результата", e);
        }
    }
}
