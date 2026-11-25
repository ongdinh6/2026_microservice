package com.minishop.events.inventory;

import java.util.UUID;

/** Kho đã giữ hàng cho đơn. Consumer: order-service → CONFIRMED. */
public record InventoryReserved(UUID orderId, UUID productId, int quantity) implements InventoryEvent {
}
