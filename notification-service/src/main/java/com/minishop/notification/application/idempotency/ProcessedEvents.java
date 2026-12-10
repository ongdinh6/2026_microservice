package com.minishop.notification.application.idempotency;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

/**
 * Idempotent Consumer: nhớ các eventId đã xử lý.
 *
 * <p>Cách dùng — gọi ĐẦU TIÊN trong use case, cùng transaction với thay đổi nghiệp vụ:
 * <pre>
 * if (!processedEvents.markProcessed(eventId)) return;   // trùng → bỏ qua
 * ... thay đổi nghiệp vụ ...
 * </pre>
 * Nghiệp vụ lỗi → transaction rollback → dòng processed_events cũng biến mất → lần retry sau xử lý lại bình thường.
 */
@Component
public class ProcessedEvents {

    private final JdbcTemplate jdbc;
    private final String consumerName;

    public ProcessedEvents(JdbcTemplate jdbc,
                           @Value("${spring.application.name}") String consumerName) {
        this.jdbc = jdbc;
        this.consumerName = consumerName;
    }

    /**
     * {@code ON CONFLICT DO NOTHING}: chèn được → 1 (lần đầu), đã có → 0 (trùng). Không ném exception.
     * Nếu 2 transaction cùng chèn 1 eventId cùng lúc, transaction sau CHỜ transaction trước xong
     * rồi mới biết kết quả → không bao giờ cả hai cùng "lần đầu".
     *
     * @return {@code true} nếu đây là lần đầu thấy event này
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean markProcessed(UUID eventId) {
        int inserted = jdbc.update("""
                INSERT INTO processed_events (event_id, consumer, processed_at)
                VALUES (?, ?, now())
                ON CONFLICT (event_id) DO NOTHING
                """, eventId, consumerName);
        return inserted == 1;
    }
}
