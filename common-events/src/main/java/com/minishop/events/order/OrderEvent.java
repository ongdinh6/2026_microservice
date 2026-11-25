package com.minishop.events.order;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * Mọi event trên topic {@code order.events}.
 *
 * <ul>
 *   <li>{@code sealed}: compiler biết TẤT CẢ loại event → {@code switch} pattern matching an toàn.</li>
 *   <li>{@code @JsonTypeInfo(property = "type")}: JSON có field {@code "type":"OrderCreated"} — tên LOGIC,
 *       không phải tên class Java → đổi package/đổi tên class không làm vỡ consumer.</li>
 * </ul>
 * Thêm event mới: thêm record + thêm vào {@code permits} + {@code @JsonSubTypes} + docs/04-event-catalog.md.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = OrderCreated.class, name = "OrderCreated"),
        @JsonSubTypes.Type(value = OrderConfirmed.class, name = "OrderConfirmed"),
        @JsonSubTypes.Type(value = OrderCancelled.class, name = "OrderCancelled")
})
public sealed interface OrderEvent permits OrderCreated, OrderConfirmed, OrderCancelled {

    java.util.UUID orderId();
}
