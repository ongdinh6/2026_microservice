package com.minishop.events.order;

import java.util.UUID;

/** Đơn hàng đã được xác nhận (kho đã giữ hàng). Consumer: notification-service (Phase 4). */
public record OrderConfirmed(UUID orderId, UUID customerId) implements OrderEvent {
}
