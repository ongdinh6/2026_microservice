package com.minishop.order.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.order.application.OrderService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Nghe kết quả giữ hàng từ inventory-service. Listener "mỏng": giải mã → gọi use case. Không có logic nghiệp vụ.
 * group-id = spring.kafka.consumer.group-id = "order-service".
 *
 * <p>Offset được commit SAU khi method này return bình thường (ack-mode: record).
 * Ném exception → không commit → Spring retry (mặc định 10 lần rồi bỏ qua — Phase 3 thay bằng DLT).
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
        log.info("Received {} key={} partition={} offset={}",
                envelope.eventType(), record.key(), record.partition(), record.offset());

        // sealed interface → compiler kiểm tra đủ mọi case; thêm event mới mà quên xử lý → lỗi compile
        switch (envelope.payload()) {
            case InventoryReserved e -> orderService.onInventoryReserved(e.orderId());
            case InventoryRejected e -> orderService.onInventoryRejected(e.orderId(), e.reason());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
