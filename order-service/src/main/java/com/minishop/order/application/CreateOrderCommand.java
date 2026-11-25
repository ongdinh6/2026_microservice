package com.minishop.order.application;

import java.util.UUID;

/**
 * Input của use case "tạo đơn". Tách khỏi DTO HTTP để tầng application không phụ thuộc tầng api
 * (sau này use case này có thể được gọi từ nơi khác, không chỉ từ REST).
 */
public record CreateOrderCommand(UUID customerId, UUID productId, int quantity) {
}
