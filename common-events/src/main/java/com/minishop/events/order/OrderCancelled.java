package com.minishop.events.order;

import java.util.UUID;

/**
 * Đơn hàng bị hủy. Consumer: notification-service (Phase 4).
 *
 * @param reason chuỗi (không phải enum Java): consumer cũ gặp giá trị mới vẫn đọc được, không vỡ deserialize.
 */
public record OrderCancelled(UUID orderId, UUID customerId, String reason) implements OrderEvent {
}
