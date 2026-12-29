package ru.shim.flowManager.mapper;

import org.mapstruct.Mapper;
import ru.shim.flowManager.dto.ConversionFlowResponse;
import ru.shim.flowManager.entity.ConversionFlowEntity;

@Mapper(componentModel = "spring")
public interface ConversionFlowMapper {

    ConversionFlowResponse toDto(ConversionFlowEntity entity);
}
