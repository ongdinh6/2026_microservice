package com.minishop.notification.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/** 1 thông báo đã gửi cho khách. Bất biến: tạo xong không sửa. */
@Entity
@Table(name = "notifications")
public class Notification {

    public enum Type { ORDER_CONFIRMED, ORDER_CANCELLED }

    @Id
    private UUID id;

    @Column(nullable = false)
    private UUID orderId;

    @Column(nullable = false)
    private UUID customerId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 30)
    private Type type;

    @Column(nullable = false, length = 500)
    private String message;

    @Column(nullable = false)
    private Instant createdAt;

    protected Notification() {
    }

    private Notification(UUID orderId, UUID customerId, Type type, String message) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.customerId = customerId;
        this.type = type;
        this.message = message;
        this.createdAt = Instant.now().truncatedTo(ChronoUnit.MICROS);
    }

    public static Notification orderConfirmed(UUID orderId, UUID customerId) {
        return new Notification(orderId, customerId, Type.ORDER_CONFIRMED,
                "Đơn hàng " + orderId + " đã được xác nhận. Cảm ơn bạn đã mua sắm!");
    }

    public static Notification orderCancelled(UUID orderId, UUID customerId, String reason) {
        return new Notification(orderId, customerId, Type.ORDER_CANCELLED,
                "Rất tiếc, đơn hàng " + orderId + " đã bị hủy. Lý do: " + describe(reason) + ".");
    }

    /** Chuyển mã lý do kỹ thuật thành câu khách đọc được. Mã lạ (contract mới hơn service) vẫn hiển thị được. */
    static String describe(String reason) {
        if (reason == null) {
            return "không xác định";
        }
        return switch (reason) {
            case "OUT_OF_STOCK" -> "sản phẩm đã hết hàng";
            case "PRODUCT_NOT_FOUND" -> "sản phẩm không tồn tại";
            case "PAYMENT_LIMIT_EXCEEDED" -> "thanh toán bị từ chối do vượt hạn mức";
            case "TIMEOUT" -> "quá thời gian xử lý (nếu đã trừ tiền, bạn sẽ được hoàn lại)";
            default -> reason;
        };
    }

    public UUID getId() { return id; }
    public UUID getOrderId() { return orderId; }
    public UUID getCustomerId() { return customerId; }
    public Type getType() { return type; }
    public String getMessage() { return message; }
    public Instant getCreatedAt() { return createdAt; }
}
