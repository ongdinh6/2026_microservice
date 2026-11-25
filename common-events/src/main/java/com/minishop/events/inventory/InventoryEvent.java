package com.minishop.events.inventory;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

import java.util.UUID;

/** Mọi event trên topic {@code inventory.events}. Xem giải thích ở {@link com.minishop.events.order.OrderEvent}. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = InventoryReserved.class, name = "InventoryReserved"),
        @JsonSubTypes.Type(value = InventoryRejected.class, name = "InventoryRejected")
})
public sealed interface InventoryEvent permits InventoryReserved, InventoryRejected {

    UUID orderId();
}
