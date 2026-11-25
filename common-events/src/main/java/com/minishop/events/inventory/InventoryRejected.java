package com.minishop.events.inventory;

import java.util.UUID;

/**
 * Kho từ chối giữ hàng. Consumer: order-service → CANCELLED.
 *
 * @param reason {@link #OUT_OF_STOCK} hoặc {@link #PRODUCT_NOT_FOUND} (chuỗi, để có thể thêm lý do mới mà không vỡ consumer cũ)
 */
public record InventoryRejected(UUID orderId, UUID productId, String reason) implements InventoryEvent {

    public static final String OUT_OF_STOCK = "OUT_OF_STOCK";
    public static final String PRODUCT_NOT_FOUND = "PRODUCT_NOT_FOUND";
}
