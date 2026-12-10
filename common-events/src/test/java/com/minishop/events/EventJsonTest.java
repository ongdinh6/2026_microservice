package com.minishop.events;

import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.events.payment.PaymentCompleted;
import com.minishop.events.payment.PaymentEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventJsonTest {

    @Test
    void roundTripKeepsConcreteTypeAndMetadata() {
        var created = new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), 2);
        var envelope = EventEnvelope.of(created.orderId().toString(), created);

        String json = EventJson.write(envelope);
        EventEnvelope<OrderEvent> decoded = EventJson.readOrderEvent(json);

        assertThat(json).contains("\"type\":\"OrderCreated\"");
        assertThat(json).contains("\"eventType\":\"OrderCreated\"");
        assertThat(json).doesNotContain("com.minishop");                 // không lộ tên class Java
        assertThat(json).contains("\"occurredAt\":\"");                   // thời gian dạng ISO-8601, không phải số
        assertThat(decoded).isEqualTo(envelope);
        assertThat(decoded.payload()).isInstanceOf(OrderCreated.class);
    }

    @Test
    void correlationIdTravelsInsideTheEvent() {
        var created = new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), 1);

        String json = EventJson.write(EventEnvelope.of(created.orderId().toString(), created, "cid-123"));

        assertThat(json).contains("\"correlationId\":\"cid-123\"");
        assertThat(EventJson.readOrderEvent(json).correlationId()).isEqualTo("cid-123");
    }

    @Test
    void inventoryEventRoundTrip() {
        var rejected = new InventoryRejected(UUID.randomUUID(), UUID.randomUUID(), InventoryRejected.OUT_OF_STOCK);

        EventEnvelope<InventoryEvent> decoded =
                EventJson.readInventoryEvent(EventJson.write(EventEnvelope.of(rejected.orderId().toString(), rejected)));

        assertThat(decoded.payload()).isEqualTo(rejected);
    }

    /** BigDecimal đi qua JSON không được mất độ chính xác (không dùng double cho tiền). */
    @Test
    void paymentEventRoundTripKeepsExactAmount() {
        var completed = new PaymentCompleted(UUID.randomUUID(), new BigDecimal("1500000.10"));

        EventEnvelope<PaymentEvent> decoded =
                EventJson.readPaymentEvent(EventJson.write(EventEnvelope.of(completed.orderId().toString(), completed)));

        assertThat(decoded.payload()).isEqualTo(completed);
    }

    /** Event InventoryReserved ghi từ trước Phase 6 không có "amount" → đọc được, amount = null. */
    @Test
    void oldInventoryReservedWithoutAmountIsStillReadable() {
        String json = """
                {"eventId":"%s","eventType":"InventoryReserved","version":1,"aggregateId":"a",
                 "occurredAt":"2026-11-24T10:00:00Z",
                 "payload":{"type":"InventoryReserved","orderId":"%s","productId":"%s","quantity":1}}
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        assertThat(EventJson.readInventoryEvent(json).payload())
                .isInstanceOfSatisfying(InventoryReserved.class, r -> assertThat(r.amount()).isNull());
    }

    /** Producer mới thêm field "discount" → consumer cũ vẫn đọc được. */
    @Test
    void unknownFieldsAreIgnored() {
        String json = """
                {"eventId":"%s","eventType":"OrderCreated","version":1,"aggregateId":"a",
                 "occurredAt":"2026-11-24T10:00:00Z","newMetaField":"x",
                 "payload":{"type":"OrderCreated","orderId":"%s","customerId":"%s","productId":"%s","quantity":1,"discount":5}}
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID());

        assertThat(EventJson.readOrderEvent(json).payload()).isInstanceOf(OrderCreated.class);
    }

    /** Producer mới thêm loại event → consumer cũ nhận payload null (bỏ qua), không ném lỗi. */
    @Test
    void unknownEventTypeGivesNullPayload() {
        String json = """
                {"eventId":"%s","eventType":"OrderShipped","version":1,"aggregateId":"a",
                 "occurredAt":"2026-11-24T10:00:00Z","payload":{"type":"OrderShipped","orderId":"%s"}}
                """.formatted(UUID.randomUUID(), UUID.randomUUID());

        EventEnvelope<OrderEvent> decoded = EventJson.readOrderEvent(json);

        assertThat(decoded.eventType()).isEqualTo("OrderShipped");
        assertThat(decoded.payload()).isNull();
    }

    @Test
    void malformedJsonThrowsDecodingException() {
        assertThatThrownBy(() -> EventJson.readOrderEvent("{ not json"))
                .isInstanceOf(EventJson.EventDecodingException.class);
    }
}
