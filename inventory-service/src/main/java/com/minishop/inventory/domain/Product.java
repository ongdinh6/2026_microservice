package com.minishop.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.UUID;

/**
 * Sản phẩm + số lượng còn có thể bán.
 *
 * <p>Listener chạy 3 thread song song: 2 đơn KHÁC nhau (khác partition) có thể cùng trừ kho 1 sản phẩm cùng lúc.
 * Không khóa → "lost update" (cả 2 đọc 10, cả 2 ghi 9 → mất 1 lần trừ). {@code @Version} chặn điều đó.
 */
@Entity
@Table(name = "products")
public class Product {

    @Id
    private UUID id;

    @Column(nullable = false, length = 200)
    private String name;

    @Column(nullable = false)
    private int availableQuantity;

    /** Tiền luôn dùng BigDecimal, không dùng double (0.1 + 0.2 != 0.3). */
    @Column(nullable = false, precision = 15, scale = 2)
    private BigDecimal price;

    /** Optimistic locking (Phase 3). Wrapper Long: null = entity mới → Spring Data persist() thay vì merge(). */
    @Version
    private Long version;

    protected Product() {
    }

    private Product(UUID id, String name, int availableQuantity, BigDecimal price) {
        this.id = id;
        this.name = name;
        this.availableQuantity = availableQuantity;
        this.price = price;
    }

    public static Product create(String name, int availableQuantity, BigDecimal price) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(price, "price");
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("availableQuantity must be >= 0");
        }
        return new Product(UUID.randomUUID(), name, availableQuantity, price);
    }

    /**
     * Giữ hàng: đủ thì trừ kho và trả {@code true}; không đủ thì KHÔNG thay đổi gì và trả {@code false}.
     * "Không đủ hàng" là kết quả nghiệp vụ bình thường, không phải lỗi → không ném exception.
     */
    public boolean reserve(int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive but was " + quantity);
        }
        if (availableQuantity < quantity) {
            return false;
        }
        availableQuantity -= quantity;
        return true;
    }

    /** Compensation: trả lại hàng đã giữ. */
    public void release(int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive but was " + quantity);
        }
        availableQuantity += quantity;
    }

    public BigDecimal priceOf(int quantity) {
        return price.multiply(BigDecimal.valueOf(quantity));
    }

    public UUID getId() { return id; }
    public String getName() { return name; }
    public int getAvailableQuantity() { return availableQuantity; }
    public BigDecimal getPrice() { return price; }
    public Long getVersion() { return version; }
}
