package com.minishop.order.api.dto;

import com.minishop.order.domain.Order;
import com.minishop.order.domain.OrderStatus;

import java.time.Instant;
import java.util.UUID;

/** DTO trả ra ngoài — KHÔNG trả entity JPA trực tiếp (tránh lộ field nội bộ như version, lazy-loading lỗi...). */
public record OrderResponse(
        UUID id,
        UUID customerId,
        UUID productId,
        int quantity,
        OrderStatus status,
        String cancelReason,
        Instant createdAt,
        Instant updatedAt
) {
    public static OrderResponse from(Order o) {
        return new OrderResponse(o.getId(), o.getCustomerId(), o.getProductId(), o.getQuantity(),
                o.getStatus(), o.getCancelReason(), o.getCreatedAt(), o.getUpdatedAt());
    }
}
