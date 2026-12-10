package com.minishop.order.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.payment.PaymentCompleted;
import com.minishop.events.payment.PaymentEvent;
import com.minishop.events.payment.PaymentFailed;
import com.minishop.order.application.OrderService;
import com.minishop.order.observability.Correlation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Nghe kết quả thanh toán (Phase 6) → kết thúc saga: CONFIRMED hoặc CANCELLED. */
@Component
class PaymentEventsListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventsListener.class);

    private final OrderService orderService;

    PaymentEventsListener(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = Topics.PAYMENT_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<PaymentEvent> envelope = EventJson.readPaymentEvent(record.value());
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(record, envelope);
        }
    }

    private void handle(ConsumerRecord<String, String> record, EventEnvelope<PaymentEvent> envelope) {
        log.info("Received {} eventId={} key={} partition={} offset={}",
                envelope.eventType(), envelope.eventId(), record.key(), record.partition(), record.offset());

        switch (envelope.payload()) {
            case PaymentCompleted e -> orderService.onPaymentCompleted(envelope.eventId(), e.orderId());
            case PaymentFailed e -> orderService.onStepFailed(envelope.eventId(), e.orderId(), e.reason());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
