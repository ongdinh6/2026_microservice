package com.minishop.order.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderEvent;
import com.minishop.order.application.OrderEventPublisher;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Gửi OrderEvent lên topic order.events. */
@Component
class KafkaOrderEventPublisher implements OrderEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;

    KafkaOrderEventPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Override
    public void publish(OrderEvent event) {
        EventEnvelope<OrderEvent> envelope = EventEnvelope.of(event.orderId().toString(), event);

        // KEY = orderId → mọi event của 1 đơn vào CÙNG partition → giữ đúng thứ tự (Lab 01).
        ProducerRecord<String, String> record =
                new ProducerRecord<>(Topics.ORDER_EVENTS, envelope.aggregateId(), EventJson.write(envelope));
        // Header: đọc/lọc nhanh trên Kafka UI mà không cần parse body
        record.headers()
                .add("eventId", envelope.eventId().toString().getBytes(UTF_8))
                .add("eventType", envelope.eventType().getBytes(UTF_8));

        // send() là BẤT ĐỒNG BỘ: trả về ngay, message nằm trong buffer, gửi thật sau vài ms.
        // KHÔNG bao giờ "fire-and-forget" im lặng: luôn xử lý kết quả để thấy lỗi.
        kafka.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("FAILED to publish {} orderId={} — event is LOST (Phase 3 Outbox fixes this)",
                        envelope.eventType(), envelope.aggregateId(), ex);
            } else {
                var meta = result.getRecordMetadata();
                log.info("Published {} key={} → {}-{}@{}", envelope.eventType(), envelope.aggregateId(),
                        meta.topic(), meta.partition(), meta.offset());
            }
        });
    }
}
