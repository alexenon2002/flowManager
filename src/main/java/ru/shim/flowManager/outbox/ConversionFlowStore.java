package ru.shim.flowManager.outbox;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.shim.flowManager.entity.ConversionFlowEntity;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.repository.ConversionFlowRepository;
import ru.shim.flowManager.repository.OutboxEventRepository;

@Component
@RequiredArgsConstructor
public class ConversionFlowStore {

    private final ConversionFlowRepository flowRepository;
    private final OutboxEventRepository outboxRepository;

    @Transactional
    public void saveFlowWithEvent(ConversionFlowEntity flow, OutboxEventEntity event) {
        flowRepository.save(flow);
        outboxRepository.save(event);
    }
}
