package com.minishop.order.domain;

/**
 * Vòng đời đơn hàng:
 * <pre>
 * PENDING ──(đã thu tiền)────────────────────────────▶ CONFIRMED
 * PENDING ──(kho từ chối / thanh toán lỗi / timeout)──▶ CANCELLED
 * </pre>
 * CONFIRMED và CANCELLED là trạng thái cuối (terminal) — không chuyển tiếp được nữa.
 */
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    CANCELLED
}
