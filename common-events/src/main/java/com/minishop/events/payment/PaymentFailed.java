package com.minishop.events.payment;

import java.util.UUID;

/** Không thu được tiền. Consumer: order-service → CANCELLED → OrderCancelled → inventory-service hoàn kho. */
public record PaymentFailed(UUID orderId, String reason) implements PaymentEvent {

    public static final String LIMIT_EXCEEDED = "PAYMENT_LIMIT_EXCEEDED";
}
