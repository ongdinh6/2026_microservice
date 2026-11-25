package com.minishop.inventory.application;

import com.minishop.events.inventory.InventoryEvent;

/** Port phát event — tầng application không biết Kafka (xem order-service: OrderEventPublisher). */
public interface InventoryEventPublisher {

    void publish(InventoryEvent event);
}
