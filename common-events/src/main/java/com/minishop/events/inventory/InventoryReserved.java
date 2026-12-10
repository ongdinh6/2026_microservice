package com.minishop.events.inventory;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Kho đã giữ hàng cho đơn. Consumer: payment-service → thu tiền (Phase 6; trước đó order-service dùng để CONFIRM).
 *
 * @param amount tổng tiền = đơn giá × số lượng. Field THÊM ở Phase 6 (additive): event cũ trong topic không có
 *               → {@code null} → payment-service bỏ qua (đơn của event cũ đã xong từ lâu, không được thu tiền).
 */
public record InventoryReserved(UUID orderId, UUID productId, int quantity, BigDecimal amount) implements InventoryEvent {
}
