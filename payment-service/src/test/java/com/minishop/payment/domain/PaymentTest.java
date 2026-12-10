package com.minishop.payment.domain;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentTest {

    private static final BigDecimal LIMIT = new BigDecimal("1000");

    @Test
    void chargesUpToAndIncludingTheLimit() {
        assertThat(charge("1000.00").getStatus()).isEqualTo(Payment.Status.COMPLETED);
        assertThat(charge("1000.01").getStatus()).isEqualTo(Payment.Status.FAILED);
    }

    @Test
    void refundsOnlyOnceAndOnlyWhenCharged() {
        Payment completed = charge("10");
        assertThat(completed.refund()).isTrue();
        assertThat(completed.refund()).isFalse();
        assertThat(completed.getStatus()).isEqualTo(Payment.Status.REFUNDED);

        assertThat(charge("2000").refund()).isFalse();
        assertThat(Payment.cancelledBeforeCharge(UUID.randomUUID()).refund()).isFalse();
    }

    @Test
    void rejectsNegativeAmount() {
        assertThatThrownBy(() -> charge("-1")).isInstanceOf(IllegalArgumentException.class);
    }

    private static Payment charge(String amount) {
        return Payment.charge(UUID.randomUUID(), new BigDecimal(amount), LIMIT);
    }
}
