package com.minishop.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Thanh toán của 1 đơn.
 * <pre>
 * (chưa có) ──thu được──▶ COMPLETED ──đơn bị hủy──▶ REFUNDED
 * (chưa có) ──từ chối───▶ FAILED
 * (chưa có) ──đơn bị hủy TRƯỚC khi thu──▶ CANCELLED   ("bia mộ": chặn lệnh thu tiền đến sau)
 * </pre>
 */
@Entity
@Table(name = "payments")
public class Payment {

    public enum Status { COMPLETED, FAILED, REFUNDED, CANCELLED }

    @Id
    private UUID orderId;

    @Column(nullable = false, precision = 15, scale = 2)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private Status status;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    protected Payment() {
    }

    private Payment(UUID orderId, BigDecimal amount, Status status) {
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
        this.createdAt = now();
        this.updatedAt = createdAt;
    }

    /** Giả lập cổng thanh toán: từ chối khi vượt hạn mức. */
    public static Payment charge(UUID orderId, BigDecimal amount, BigDecimal limit) {
        if (amount.signum() < 0) {
            throw new IllegalArgumentException("amount must not be negative but was " + amount);
        }
        return new Payment(orderId, amount, amount.compareTo(limit) <= 0 ? Status.COMPLETED : Status.FAILED);
    }

    public static Payment cancelledBeforeCharge(UUID orderId) {
        return new Payment(orderId, BigDecimal.ZERO, Status.CANCELLED);
    }

    /** Compensation. @return {@code true} nếu vừa hoàn tiền; {@code false} nếu không có gì để hoàn. */
    public boolean refund() {
        if (status != Status.COMPLETED) {
            return false;
        }
        status = Status.REFUNDED;
        updatedAt = now();
        return true;
    }

    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    public UUID getOrderId() { return orderId; }
    public BigDecimal getAmount() { return amount; }
    public Status getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
