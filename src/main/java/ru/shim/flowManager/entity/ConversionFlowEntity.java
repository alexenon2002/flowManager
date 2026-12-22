package ru.shim.flowManager.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.CreationTimestamp;
import ru.shim.flowManager.status.FlowStatus;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "file_flows")
@Getter
@Setter
@NoArgsConstructor
public class ConversionFlowEntity {

    @Id
    private UUID id;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private FlowStatus status;

    @Column(name = "original_path")
    private String originalPath;

    @Column(name = "converted_path")
    private String convertedPath;

    @Column(name = "error_message")
    private String errorMessage;

    @CreationTimestamp
    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;

    @PrePersist
    void onCreate() {
        createdAt = LocalDateTime.now();
        updatedAt = createdAt;
    }

    @PreUpdate
    void onUpdate() {
        updatedAt = LocalDateTime.now();
    }
}
