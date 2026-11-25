package com.minishop.inventory.messaging.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Lấy & KHÓA các dòng NEW cũ nhất.
     * {@code FOR UPDATE SKIP LOCKED}: nếu chạy 2 instance order-service, instance thứ 2 BỎ QUA các dòng
     * instance 1 đang khóa thay vì chờ → hai relay không bao giờ gửi cùng 1 dòng cùng lúc.
     */
    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'NEW'
            ORDER BY created_at
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockNextBatch(@Param("limit") int limit);

    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.status = com.minishop.inventory.messaging.outbox.OutboxEvent.Status.SENT AND e.sentAt < :before")
    int deleteSentBefore(@Param("before") Instant before);

    long countByStatus(OutboxEvent.Status status);
}
