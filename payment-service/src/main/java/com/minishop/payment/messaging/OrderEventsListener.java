package com.minishop.payment.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.payment.application.PaymentService;
import com.minishop.payment.observability.Correlation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Đơn bị hủy → hoàn tiền (compensation). */
@Component
class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final PaymentService paymentService;

    OrderEventsListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = Topics.ORDER_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<OrderEvent> envelope = EventJson.readOrderEvent(record.value());
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(envelope);
        }
    }

    private void handle(EventEnvelope<OrderEvent> envelope) {
        switch (envelope.payload()) {
            case OrderCancelled e -> paymentService.onOrderCancelled(envelope.eventId(), e);
            case OrderCreated e -> log.debug("Ignore OrderCreated orderId={}", e.orderId());   // chờ kho giữ hàng xong
            case OrderConfirmed e -> log.debug("Ignore OrderConfirmed orderId={}", e.orderId());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
