package com.minishop.order.api.dto;

import com.minishop.order.application.CreateOrderCommand;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.util.UUID;

/**
 * Body của POST /api/orders. Validate ở "cửa ngõ" (tầng api) để trả lỗi 400 rõ ràng cho client;
 * domain vẫn tự kiểm tra lần nữa (Order.create) — phòng thủ 2 lớp.
 *
 * <p>Dùng {@code Integer} (không phải {@code int}) để phân biệt "không gửi" (null → lỗi @NotNull) với 0.
 */
public record CreateOrderRequest(
        @NotNull UUID customerId,
        @NotNull UUID productId,
        @NotNull @Positive @Max(100) Integer quantity
) {
    public CreateOrderCommand toCommand() {
        return new CreateOrderCommand(customerId, productId, quantity);
    }
}
