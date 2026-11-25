package com.minishop.events.order;

import java.util.UUID;

/** Đơn hàng mới được tạo (PENDING). Consumer: inventory-service → giữ hàng. */
public record OrderCreated(UUID orderId, UUID customerId, UUID productId, int quantity) implements OrderEvent {
}
