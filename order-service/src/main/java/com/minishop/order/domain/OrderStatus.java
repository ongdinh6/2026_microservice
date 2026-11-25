package com.minishop.order.domain;

/**
 * Vòng đời đơn hàng:
 * <pre>
 * PENDING ──(kho giữ hàng OK)──▶ CONFIRMED
 * PENDING ──(kho từ chối)──────▶ CANCELLED
 * </pre>
 * CONFIRMED và CANCELLED là trạng thái cuối (terminal) — không chuyển tiếp được nữa.
 */
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    CANCELLED
}
