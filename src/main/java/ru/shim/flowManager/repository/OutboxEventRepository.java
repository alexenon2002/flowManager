package ru.shim.flowManager.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;
import ru.shim.flowManager.entity.OutboxEventEntity;
import ru.shim.flowManager.status.OutboxStatus;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'PENDING'
              AND attempts < :maxAttempts
              AND (lease_until IS NULL OR lease_until < now())
            ORDER BY created_at
            LIMIT :limit
            """, nativeQuery = true)
    List<OutboxEventEntity> findPendingBatch(@Param("limit") int limit,
                                             @Param("maxAttempts") int maxAttempts);

    @Modifying
    @Transactional
    @Query("""
            UPDATE OutboxEventEntity e
            SET e.attempts = e.attempts + 1, e.leaseUntil = :nextAttemptAt
            WHERE e.id = :id
            """)
    void recordFailure(@Param("id") UUID id,
                       @Param("nextAttemptAt") OffsetDateTime nextAttemptAt);

    @Modifying
    @Transactional
    @Query("""
            UPDATE OutboxEventEntity e
            SET e.status = :failed
            WHERE e.status = :pending AND e.attempts >= :maxAttempts
            """)
    int failExhausted(@Param("failed") OutboxStatus failed,
                      @Param("pending") OutboxStatus pending,
                      @Param("maxAttempts") int maxAttempts);

    @Modifying
    @Transactional
    @Query("""
            UPDATE OutboxEventEntity e
            SET e.status = :status, e.publishedAt = :now
            WHERE e.id = :id
            """)
    void markPublished(@Param("id") UUID id,
                       @Param("status") OutboxStatus status,
                       @Param("now") OffsetDateTime now);
}

