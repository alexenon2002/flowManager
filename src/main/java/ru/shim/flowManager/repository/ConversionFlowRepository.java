package ru.shim.flowManager.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.shim.flowManager.entity.ConversionFlowEntity;

import java.util.UUID;

public interface ConversionFlowRepository extends JpaRepository<ConversionFlowEntity, UUID> {
}
