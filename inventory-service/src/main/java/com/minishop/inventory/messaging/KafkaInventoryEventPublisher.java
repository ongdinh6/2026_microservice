package com.minishop.inventory.messaging;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.inventory.application.InventoryEventPublisher;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Gửi InventoryEvent lên inventory.events. KEY = orderId (không phải productId!) — xem docs/04-event-catalog.md. */
@Component
class KafkaInventoryEventPublisher implements InventoryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaInventoryEventPublisher.class);

    private final KafkaTemplate<String, String> kafka;

    KafkaInventoryEventPublisher(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Override
    public void publish(InventoryEvent event) {
        EventEnvelope<InventoryEvent> envelope = EventEnvelope.of(event.orderId().toString(), event);
        ProducerRecord<String, String> record =
                new ProducerRecord<>(Topics.INVENTORY_EVENTS, envelope.aggregateId(), EventJson.write(envelope));
        record.headers()
                .add("eventId", envelope.eventId().toString().getBytes(UTF_8))
                .add("eventType", envelope.eventType().getBytes(UTF_8));

        kafka.send(record).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("FAILED to publish {} orderId={}", envelope.eventType(), envelope.aggregateId(), ex);
            } else {
                var meta = result.getRecordMetadata();
                log.info("Published {} key={} → {}-{}@{}", envelope.eventType(), envelope.aggregateId(),
                        meta.topic(), meta.partition(), meta.offset());
            }
        });
    }
}
