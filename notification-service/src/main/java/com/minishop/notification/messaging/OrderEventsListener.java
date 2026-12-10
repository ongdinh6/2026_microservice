package com.minishop.notification.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.notification.observability.Correlation;
import com.minishop.notification.application.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Nghe order.events với group "notification-service" — KHÁC group của inventory-service.
 * ⇒ Cả 2 service đều nhận MỌI event của order.events, mỗi bên tự giữ offset riêng (Lab 01, B6).
 * Thêm service này KHÔNG cần sửa order-service: đó là sức mạnh của pub/sub.
 */
@Component
class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final NotificationService notificationService;

    OrderEventsListener(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<OrderEvent> envelope = EventJson.readOrderEvent(record.value());
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(record, envelope);
        }
    }

    private void handle(ConsumerRecord<String, String> record, EventEnvelope<OrderEvent> envelope) {
        log.debug("Received {} eventId={} key={} partition={} offset={}",
                envelope.eventType(), envelope.eventId(), record.key(), record.partition(), record.offset());

        switch (envelope.payload()) {
            case OrderConfirmed e -> notificationService.onOrderConfirmed(envelope.eventId(), e);
            case OrderCancelled e -> notificationService.onOrderCancelled(envelope.eventId(), e);
            // Đơn mới tạo: chưa có gì để báo khách (chờ kết quả giữ hàng)
            case OrderCreated e -> log.debug("Ignore OrderCreated orderId={}", e.orderId());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
