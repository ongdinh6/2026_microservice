package com.minishop.payment.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.payment.application.PaymentService;
import com.minishop.payment.observability.Correlation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Kho đã giữ hàng → thu tiền. */
@Component
class InventoryEventsListener {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventsListener.class);

    private final PaymentService paymentService;

    InventoryEventsListener(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = Topics.INVENTORY_EVENTS)
    void on(ConsumerRecord<String, String> record) {
        EventEnvelope<InventoryEvent> envelope = EventJson.readInventoryEvent(record.value());
        try (Correlation.Scope ignored = Correlation.bind(envelope.correlationId())) {
            handle(envelope);
        }
    }

    private void handle(EventEnvelope<InventoryEvent> envelope) {
        switch (envelope.payload()) {
            case InventoryReserved e -> paymentService.onInventoryReserved(envelope.eventId(), e);
            case InventoryRejected e -> log.debug("Ignore InventoryRejected orderId={}", e.orderId());
            case null -> log.debug("Ignore unknown eventType={}", envelope.eventType());
        }
    }
}
