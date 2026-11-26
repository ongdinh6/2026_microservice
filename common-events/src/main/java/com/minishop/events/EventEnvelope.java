package com.minishop.events;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/**
 * "Phong bì" chung cho mọi event. Metadata nằm ngoài, nội dung nghiệp vụ nằm trong {@code payload}.
 *
 * @param eventId       duy nhất cho MỖI lần phát sinh sự kiện — Phase 3 dùng để chống xử lý trùng (idempotency)
 * @param eventType     tên logic, ví dụ "OrderCreated" (= tên record, = type trong payload)
 * @param version       version schema của payload, bắt đầu = 1; tăng khi có thay đổi KHÔNG tương thích
 * @param aggregateId   id của thực thể sinh ra event (orderId) — cũng là Kafka key
 * @param occurredAt    thời điểm sự kiện xảy ra
 * @param correlationId truy vết 1 luồng nghiệp vụ xuyên service (Phase 5); có thể null
 * @param payload       nội dung — null nếu consumer không nhận ra loại event (contract mới hơn consumer)
 */
public record EventEnvelope<T>(
        UUID eventId,
        String eventType,
        int version,
        String aggregateId,
        Instant occurredAt,
        String correlationId,
        T payload
) {
    public static final int CURRENT_VERSION = 1;

    /** Tạo envelope mới cho 1 sự kiện vừa xảy ra (không có correlationId). */
    public static <T> EventEnvelope<T> of(String aggregateId, T payload) {
        return of(aggregateId, payload, null);
    }

    /**
     * Tạo envelope mới, mang theo correlationId của luồng nghiệp vụ hiện tại (Phase 5).
     * correlationId nằm TRONG event (không chỉ ở Kafka header) → đi qua được Outbox, nơi trace tự động bị đứt.
     */
    public static <T> EventEnvelope<T> of(String aggregateId, T payload, String correlationId) {
        Objects.requireNonNull(aggregateId, "aggregateId");
        Objects.requireNonNull(payload, "payload");
        return new EventEnvelope<>(
                UUID.randomUUID(),
                payload.getClass().getSimpleName(),
                CURRENT_VERSION,
                aggregateId,
                Instant.now().truncatedTo(ChronoUnit.MICROS),
                correlationId,
                payload);
    }
}
