package com.minishop.order.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/**
 * Aggregate "Order" — chứa dữ liệu VÀ luật nghiệp vụ (state machine).
 *
 * <p>Nguyên tắc: mọi thay đổi trạng thái đi qua method của entity ({@link #confirm()}, {@link #cancel(String)}),
 * không có setter công khai → không ai "lỡ tay" đặt status sai từ controller hay listener.
 */
@Entity
@Table(name = "orders")
public class Order {

    @Id
    private UUID id;

    @Column(nullable = false)
    private UUID customerId;

    @Column(nullable = false)
    private UUID productId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)   // lưu "PENDING" thay vì số 0 → đổi thứ tự enum không làm hỏng dữ liệu
    @Column(nullable = false, length = 20)
    private OrderStatus status;

    @Column(length = 100)
    private String cancelReason;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    /**
     * Optimistic locking: Hibernate tự thêm "WHERE version = ?" khi UPDATE.
     * Dùng kiểu wrapper {@code Long} (không phải {@code long}): khi id được gán sẵn (UUID),
     * Spring Data dựa vào version == null để biết entity là MỚI → gọi persist() thay vì merge() (đỡ 1 câu SELECT).
     */
    @Version
    private Long version;

    /**
     * Postgres TIMESTAMPTZ chỉ lưu tới micro giây; Instant.now() trên Windows có tới 100 nano giây.
     * Làm tròn ngay từ đầu → giá trị trong bộ nhớ và trong DB luôn giống nhau (POST và GET trả cùng createdAt).
     */
    private static Instant now() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    /** Chỉ dành cho JPA/Hibernate. */
    protected Order() {
    }

    private Order(UUID id, UUID customerId, UUID productId, int quantity, Instant now) {
        this.id = id;
        this.customerId = customerId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = OrderStatus.PENDING;
        this.createdAt = now;
        this.updatedAt = now;
    }

    /**
     * Factory method — cách DUY NHẤT để tạo đơn mới. Đơn mới luôn ở trạng thái PENDING.
     * ID sinh ở ứng dụng (không dùng auto-increment của DB) → biết ID ngay, sau này dùng làm Kafka key.
     */
    public static Order create(UUID customerId, UUID productId, int quantity) {
        Objects.requireNonNull(customerId, "customerId must not be null");
        Objects.requireNonNull(productId, "productId must not be null");
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive but was " + quantity);
        }
        return new Order(UUID.randomUUID(), customerId, productId, quantity, now());
    }

    /**
     * PENDING → CONFIRMED.
     *
     * @return {@code true} nếu đã chuyển trạng thái; {@code false} nếu bỏ qua vì đơn không còn PENDING
     *         (ví dụ event đến trùng hoặc trễ — sẽ gặp từ Phase 2). Không ném exception: event trùng là chuyện bình thường.
     */
    public boolean confirm() {
        if (status != OrderStatus.PENDING) {
            return false;
        }
        status = OrderStatus.CONFIRMED;
        updatedAt = now();
        return true;
    }

    /**
     * PENDING → CANCELLED.
     *
     * @return {@code true} nếu đã chuyển trạng thái; {@code false} nếu bỏ qua.
     */
    public boolean cancel(String reason) {
        if (status != OrderStatus.PENDING) {
            return false;
        }
        status = OrderStatus.CANCELLED;
        cancelReason = reason;
        updatedAt = now();
        return true;
    }

    public UUID getId() { return id; }
    public UUID getCustomerId() { return customerId; }
    public UUID getProductId() { return productId; }
    public int getQuantity() { return quantity; }
    public OrderStatus getStatus() { return status; }
    public String getCancelReason() { return cancelReason; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
    public Long getVersion() { return version; }
}
