package com.minishop.inventory.messaging.outbox;

import com.minishop.events.EventEnvelope;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.inventory.application.InventoryEventPublisher;
import com.minishop.inventory.observability.Correlation;
import org.springframework.stereotype.Component;

/** Phase 3: "publish" = ghi vào outbox trong transaction của use case. KEY = orderId (không phải productId). */
@Component
class OutboxInventoryEventPublisher implements InventoryEventPublisher {

    private final OutboxWriter outbox;

    OutboxInventoryEventPublisher(OutboxWriter outbox) {
        this.outbox = outbox;
    }

    @Override
    public void publish(InventoryEvent event) {
        outbox.write(Topics.INVENTORY_EVENTS, "Reservation", EventEnvelope.of(event.orderId().toString(), event, Correlation.current()));
    }
}
