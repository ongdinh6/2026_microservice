package com.minishop.events.payment;

import java.math.BigDecimal;
import java.util.UUID;

/** Đã thu tiền. Consumer: order-service → CONFIRMED. */
public record PaymentCompleted(UUID orderId, BigDecimal amount) implements PaymentEvent {
}
