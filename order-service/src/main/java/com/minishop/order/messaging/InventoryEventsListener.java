package com.minishop.order.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.order.application.OrderService;
import com.minishop.order.observability.Correlation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Nghe kết quả giữ hàng từ inventory-service. Listener "mỏng": giải mã → gọi use case. Không có logic nghiệp vụ.
 *
 * <p>Exception thoát khỏi method này → {@code KafkaConfig.kafkaErrorHandler}: retry hoặc đẩy vào DLT.
 * JSON hỏng → {@link EventJson.EventDecodingException} → DLT ngay (không retry).
 */
@Component
class InventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventsListener.class);

    private final OrderService orderService;

    InventoryEventsListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<InventoryEvent> envelope = EventJson.readInventoryEvent(record.value());
        // Phase 5: tiếp nối "mã vụ việc" từ event → log của use case + event phát tiếp đều mang cùng correlationId
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(record, envelope);
        }
    }

    private void handle(ConsumerRecord<String, String> record, EventEnvelope<InventoryEvent> envelope) {
        log.info("Received {} eventId={} key={} partition={} offset={}",
                envelope.eventType(), envelope.eventId(), record.key(), record.partition(), record.offset());

        switch (envelope.payload()) {
            // Phase 6: CỐ Ý không đổi trạng thái. inventory.events và payment.events là 2 topic → không có thứ tự giữa chúng;
            // nếu bắt buộc "Reserved rồi mới Confirmed" thì PaymentCompleted đến trước sẽ làm đơn kẹt. Xem ADR-0007.
            case InventoryReserved e -> log.info("Stock reserved, waiting for payment orderId={}", e.orderId());
            // eventId đi kèm để use case chống xử lý trùng (idempotency)
            case InventoryRejected e -> orderService.onStepFailed(envelope.eventId(), e.orderId(), e.reason());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
