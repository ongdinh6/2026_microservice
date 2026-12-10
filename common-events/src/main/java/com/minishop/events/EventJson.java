package com.minishop.events;

import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.order.OrderEvent;
import com.minishop.events.payment.PaymentEvent;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/**
 * Chuyển event ⇄ chuỗi JSON. Kafka chỉ chở String (StringSerializer) — xem docs/adr/0005.
 *
 * <p>Cấu hình "chịu đựng" (tolerant reader) để contract tiến hóa được mà không vỡ consumer cũ:
 * <ul>
 *   <li>Field lạ (producer mới thêm field) → bỏ qua.</li>
 *   <li>Loại event lạ (producer mới thêm event type) → {@code payload = null}; consumer log rồi bỏ qua.</li>
 * </ul>
 */
public final class EventJson {

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(DeserializationFeature.FAIL_ON_INVALID_SUBTYPE)
            .build();

    private static final TypeReference<EventEnvelope<OrderEvent>> ORDER_ENVELOPE = new TypeReference<>() { };
    private static final TypeReference<EventEnvelope<InventoryEvent>> INVENTORY_ENVELOPE = new TypeReference<>() { };
    private static final TypeReference<EventEnvelope<PaymentEvent>> PAYMENT_ENVELOPE = new TypeReference<>() { };

    private EventJson() {
    }

    /**
     * Phải báo cho Jackson kiểu ĐẦY ĐỦ ({@code EventEnvelope<OrderEvent>}): do type erasure, nếu chỉ đưa
     * {@code EventEnvelope<?>} thì Jackson coi payload là {@code Object} → bỏ qua {@code @JsonTypeInfo}
     * → JSON thiếu field "type" → consumer không biết đây là event gì.
     */
    public static String write(EventEnvelope<?> envelope) {
        TypeReference<?> type = switch (envelope.payload()) {
            case OrderEvent ignored -> ORDER_ENVELOPE;
            case InventoryEvent ignored -> INVENTORY_ENVELOPE;
            case PaymentEvent ignored -> PAYMENT_ENVELOPE;
            default -> throw new IllegalArgumentException(
                    "Unsupported payload type: " + envelope.payload().getClass().getName());
        };
        return MAPPER.writerFor(type).writeValueAsString(envelope);
    }

    /** @throws EventDecodingException nếu JSON hỏng — lỗi VĨNH VIỄN, retry vô ích (Phase 3: đẩy thẳng vào DLT). */
    public static EventEnvelope<OrderEvent> readOrderEvent(String json) {
        return read(json, ORDER_ENVELOPE);
    }

    /** @throws EventDecodingException nếu JSON hỏng. */
    public static EventEnvelope<InventoryEvent> readInventoryEvent(String json) {
        return read(json, INVENTORY_ENVELOPE);
    }

    /** @throws EventDecodingException nếu JSON hỏng. */
    public static EventEnvelope<PaymentEvent> readPaymentEvent(String json) {
        return read(json, PAYMENT_ENVELOPE);
    }

    private static <T> T read(String json, TypeReference<T> type) {
        try {
            return MAPPER.readValue(json, type);
        } catch (JacksonException e) {
            throw new EventDecodingException("Cannot decode event: " + e.getOriginalMessage(), e);
        }
    }

    /** Message không đọc được (JSON hỏng, sai cấu trúc). */
    public static class EventDecodingException extends RuntimeException {
        public EventDecodingException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
