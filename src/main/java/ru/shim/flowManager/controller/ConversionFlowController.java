package ru.shim.flowManager.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import ru.shim.flowManager.dto.ConversionFlowResponse;
import ru.shim.flowManager.service.ConversionFlowService;

import java.util.UUID;

@RestController
@RequestMapping("/api/files")
@RequiredArgsConstructor
public class ConversionFlowController {

    private final ConversionFlowService flowService;

    @PostMapping
    public ResponseEntity<ConversionFlowResponse> upload(@RequestParam("file") MultipartFile file) {
        ConversionFlowResponse flow = flowService.upload(file);
        return ResponseEntity.status(HttpStatus.CREATED).body(flow);
    }

    @GetMapping("/{id}/status")
    public ResponseEntity<ConversionFlowResponse> status(@PathVariable UUID id) {
        return ResponseEntity.ok(flowService.getStatus(id));
    }

    @GetMapping("/{id}/result")
    public ResponseEntity<byte[]> result(@PathVariable UUID id) {
        byte[] bytes = flowService.getResult(id);
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"result\"")
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(bytes);
    }
}
