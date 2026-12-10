package com.minishop.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Hàng đã giữ cho 1 đơn. Cần để làm COMPENSATION: {@code OrderCancelled} chỉ nói "đơn X bị hủy",
 * inventory-service phải tự nhớ đã giữ gì cho đơn X thì mới biết hoàn lại bao nhiêu.
 */
@Entity
@Table(name = "reservations")
public class Reservation {

    public enum Status { RESERVED, RELEASED, CANCELLED }

    @Id
    private UUID orderId;

    private UUID productId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private Status status;

    @Column(nullable = false)
    private Instant createdAt;

    protected Reservation() {
    }

    private Reservation(UUID orderId, UUID productId, int quantity, Status status) {
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = status;
        this.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    public static Reservation reserved(UUID orderId, UUID productId, int quantity) {
        return new Reservation(orderId, productId, quantity, Status.RESERVED);
    }

    /** "Bia mộ" (tombstone): đơn bị hủy khi chưa giữ hàng. */
    public static Reservation cancelledBeforeReserved(UUID orderId) {
        return new Reservation(orderId, null, 0, Status.CANCELLED);
    }

    /** @return {@code true} nếu hàng cần được trả lại kho; {@code false} nếu đã trả rồi hoặc chưa từng giữ. */
    public boolean release() {
        if (status != Status.RESERVED) {
            return false;
        }
        status = Status.RELEASED;
        return true;
    }

    public UUID getOrderId() { return orderId; }
    public UUID getProductId() { return productId; }
    public int getQuantity() { return quantity; }
    public Status getStatus() { return status; }
}
