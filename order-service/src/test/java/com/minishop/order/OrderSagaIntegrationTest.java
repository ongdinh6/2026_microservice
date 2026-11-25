package com.minishop.order;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.order.application.CreateOrderCommand;
import com.minishop.order.application.OrderService;
import com.minishop.order.domain.Order;
import com.minishop.order.domain.OrderRepository;
import com.minishop.order.domain.OrderStatus;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Saga phía order-service với Kafka + Postgres thật:
 * order-service publish OrderCreated → (test đóng vai inventory-service) → order-service cập nhật trạng thái.
 */
@SpringBootTest
@Import({TestcontainersConfiguration.class, KafkaTestcontainersConfiguration.class})
@Testcontainers(disabledWithoutDocker = true)
class OrderSagaIntegrationTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;

    KafkaTestConsumer orderEvents;

    @BeforeEach
    void setUp() {
        orderEvents = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.ORDER_EVENTS);
    }

    @AfterEach
    void tearDown() {
        orderEvents.close();
    }

    @Test
    void createPublishesOrderCreatedKeyedByOrderId() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 3));
        String key = order.getId().toString();

        ConsumerRecord<String, String> record = orderEvents.awaitRecord(r -> key.equals(r.key()));
        EventEnvelope<OrderEvent> envelope = EventJson.readOrderEvent(record.value());

        assertThat(envelope.eventType()).isEqualTo("OrderCreated");
        assertThat(envelope.aggregateId()).isEqualTo(key);
        assertThat(envelope.payload()).isEqualTo(
                new OrderCreated(order.getId(), order.getCustomerId(), order.getProductId(), 3));
        assertThat(record.headers().lastHeader("eventType").value()).asString().isEqualTo("OrderCreated");
    }

    @Test
    void inventoryReservedConfirmsOrderAndPublishesOrderConfirmed() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();

        sendInventoryEvent(key, new InventoryReserved(order.getId(), order.getProductId(), 1));

        awaitStatus(order.getId(), OrderStatus.CONFIRMED);
        ConsumerRecord<String, String> confirmed = orderEvents.awaitRecord(
                r -> key.equals(r.key()) && EventJson.readOrderEvent(r.value()).eventType().equals("OrderConfirmed"));
        assertThat(confirmed).isNotNull();
    }

    @Test
    void inventoryRejectedCancelsOrderWithReason() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();

        sendInventoryEvent(key, new InventoryRejected(order.getId(), order.getProductId(), InventoryRejected.OUT_OF_STOCK));

        awaitStatus(order.getId(), OrderStatus.CANCELLED);
        assertThat(orders.findById(order.getId()).orElseThrow().getCancelReason()).isEqualTo("OUT_OF_STOCK");
        ConsumerRecord<String, String> cancelled = orderEvents.awaitRecord(
                r -> key.equals(r.key()) && EventJson.readOrderEvent(r.value()).payload() instanceof OrderCancelled);
        assertThat(((OrderCancelled) EventJson.readOrderEvent(cancelled.value()).payload()).reason()).isEqualTo("OUT_OF_STOCK");
    }

    /** Event TRÙNG: state machine bỏ qua lần 2 → chỉ có 1 OrderConfirmed. (Phase 3 thêm idempotency tổng quát.) */
    @Test
    void duplicateInventoryReservedIsIgnored() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();
        var reserved = new InventoryReserved(order.getId(), order.getProductId(), 1);

        sendInventoryEvent(key, reserved);
        awaitStatus(order.getId(), OrderStatus.CONFIRMED);
        sendInventoryEvent(key, reserved);

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(orderEvents.receivedWithKey(key))
                        .filteredOn(r -> EventJson.readOrderEvent(r.value()).eventType().equals("OrderConfirmed"))
                        .hasSize(1));
    }

    private void sendInventoryEvent(String key, com.minishop.events.inventory.InventoryEvent event) {
        kafka.send(Topics.INVENTORY_EVENTS, key, EventJson.write(EventEnvelope.of(key, event)));
    }

    private void awaitStatus(UUID orderId, OrderStatus expected) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(orders.findById(orderId).orElseThrow().getStatus()).isEqualTo(expected));
    }
}
