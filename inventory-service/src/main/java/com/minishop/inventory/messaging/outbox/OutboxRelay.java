package com.minishop.inventory.messaging.outbox;

import com.minishop.inventory.observability.Correlation;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * "Người đưa thư": định kỳ lấy các dòng NEW trong outbox và gửi lên Kafka (polling publisher — ADR-0003).
 *
 * <p>Phân tích crash ("nếu process chết ngay sau dòng này thì sao?"):
 * <ul>
 *   <li>Chết TRƯỚC khi Kafka ack → dòng vẫn NEW → lần chạy sau gửi lại. <b>Không mất event.</b></li>
 *   <li>Chết SAU khi Kafka ack nhưng TRƯỚC khi commit SENT → lần sau gửi LẠI → <b>event trùng</b>.
 *       ⇒ Outbox = at-least-once ⇒ consumer BẮT BUỘC idempotent (processed_events).</li>
 * </ul>
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final KafkaTemplate<String, String> kafka;
    private final int batchSize;

    public OutboxRelay(OutboxRepository repository,
                       KafkaTemplate<String, String> kafka,
                       @Value("${app.outbox.batch-size:100}") int batchSize) {
        this.repository = repository;
        this.kafka = kafka;
        this.batchSize = batchSize;
    }

    /** fixedDelay: lần chạy sau bắt đầu SAU KHI lần trước kết thúc → không bao giờ chạy chồng nhau trong 1 instance. */
    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:500}")
    @Transactional
    public void publishPending() {
        List<OutboxEvent> batch = repository.lockNextBatch(batchSize);
        for (OutboxEvent event : batch) {
            // Relay chạy ở thread @Scheduled — không có MDC của request gốc → gắn lại từ dòng outbox để log có cid
            try (Correlation.Scope ignored = Correlation.bind(event.getCorrelationId())) {
                RecordMetadata meta = send(event);
                event.markSent();   // commit cuối method → UPDATE status = SENT
                log.info("Outbox → published {} key={} → {}-{}@{}", event.getEventType(), event.getAggregateId(),
                        meta.topic(), meta.partition(), meta.offset());
            } catch (Exception ex) {
                event.markFailedAttempt(ex.toString());
                log.warn("Outbox publish failed id={} type={} attempts={} — will retry: {}",
                        event.getId(), event.getEventType(), event.getAttempts(), ex.toString());
                // Dừng cả batch: gửi tiếp các event SAU có thể làm đảo thứ tự event của cùng 1 đơn.
                break;
            }
        }
    }

    private RecordMetadata send(OutboxEvent event) throws Exception {
        ProducerRecord<String, String> record =
                new ProducerRecord<>(event.getTopic(), event.getAggregateId(), event.getPayload());
        record.headers()
                .add("eventId", event.getId().toString().getBytes(UTF_8))
                .add("eventType", event.getEventType().getBytes(UTF_8));
        if (event.getCorrelationId() != null) {
            record.headers().add(Correlation.KAFKA_HEADER, event.getCorrelationId().getBytes(UTF_8));
        }
        // .get(): CHỜ broker xác nhận rồi mới đánh dấu SENT. Fire-and-forget ở đây = mất event.
        return kafka.send(record).get(10, TimeUnit.SECONDS).getRecordMetadata();
    }

    /** Dọn dòng SENT quá 7 ngày để bảng không phình mãi. */
    @Scheduled(cron = "${app.outbox.cleanup-cron:0 0 3 * * *}")
    @Transactional
    public void cleanup() {
        int deleted = repository.deleteSentBefore(Instant.now().minus(Duration.ofDays(7)));
        if (deleted > 0) {
            log.info("Outbox cleanup: deleted {} SENT rows older than 7 days", deleted);
        }
    }
}
