package com.minishop.inventory.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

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

    /** Optimistic locking (Phase 3). Wrapper Long: null = entity mới → Spring Data persist() thay vì merge(). */
    @Version
    private Long version;

    protected Product() {
    }

    private Product(UUID id, String name, int availableQuantity) {
        this.id = id;
        this.name = name;
        this.availableQuantity = availableQuantity;
    }

    public static Product create(String name, int availableQuantity) {
        Objects.requireNonNull(name, "name");
        if (availableQuantity < 0) {
            throw new IllegalArgumentException("availableQuantity must be >= 0");
        }
        return new Product(UUID.randomUUID(), name, availableQuantity);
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

    public UUID getId() { return id; }
    public String getName() { return name; }
    public int getAvailableQuantity() { return availableQuantity; }
    public Long getVersion() { return version; }
}
