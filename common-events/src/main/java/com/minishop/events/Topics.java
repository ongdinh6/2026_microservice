package com.minishop.events;

/** Tên topic — nguồn duy nhất. Không hard-code chuỗi topic ở nơi khác. Xem docs/04-event-catalog.md. */
public final class Topics {

    /** Owner: order-service. Key: orderId. */
    public static final String ORDER_EVENTS = "order.events";

    /** Owner: inventory-service. Key: orderId (KHÔNG phải productId — order-service cần đúng thứ tự theo đơn). */
    public static final String INVENTORY_EVENTS = "inventory.events";

    /** Owner: payment-service. Key: orderId. */
    public static final String PAYMENT_EVENTS = "payment.events";

    /** Số partition chuẩn của dự án = số consumer song song tối đa trong 1 group. */
    public static final int PARTITIONS = 3;

    private Topics() {
    }
}
