package com.minishop.inventory.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.inventory.observability.Correlation;
import com.minishop.inventory.application.InventoryService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Nghe order.events với group "inventory-service".
 * notification-service (Phase 4) cũng nghe topic này nhưng group KHÁC → cả hai đều nhận mọi event (Lab 01, B6).
 */
@Component
class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final InventoryService inventoryService;

    OrderEventsListener(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<OrderEvent> envelope = EventJson.readOrderEvent(record.value());
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(record, envelope);
        }
    }

    private void handle(ConsumerRecord<String, String> record, EventEnvelope<OrderEvent> envelope) {
        log.info("Received {} eventId={} key={} partition={} offset={}",
                envelope.eventType(), envelope.eventId(), record.key(), record.partition(), record.offset());

        switch (envelope.payload()) {
            case OrderCreated e -> inventoryService.reserve(envelope.eventId(), e);
            // Không quan tâm → bỏ qua (DEBUG), KHÔNG ném exception.
            // Phase 6: OrderCancelled sau khi đã reserve → hoàn kho (compensation).
            case OrderConfirmed e -> log.debug("Ignore OrderConfirmed orderId={}", e.orderId());
            case OrderCancelled e -> log.debug("Ignore OrderCancelled orderId={}", e.orderId());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
