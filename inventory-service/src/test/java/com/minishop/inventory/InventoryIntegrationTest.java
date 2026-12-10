package com.minishop.inventory;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.inventory.domain.Product;
import com.minishop.inventory.domain.ProductRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.List;
import java.math.BigDecimal;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Saga phía inventory-service: test đóng vai order-service gửi OrderCreated, quan sát inventory.events.
 * Mỗi test tạo sản phẩm RIÊNG → không ảnh hưởng nhau và không phụ thuộc dữ liệu seed.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class InventoryIntegrationTest {

    private static final BigDecimal PRICE = new BigDecimal("100.00");

    @Autowired ProductRepository products;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired JdbcTemplate jdbc;

    KafkaTestConsumer inventoryEvents;

    @BeforeEach
    void setUp() {
        inventoryEvents = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.INVENTORY_EVENTS);
    }

    @AfterEach
    void tearDown() {
        inventoryEvents.close();
    }

    @Test
    void reservesStockAndPublishesInventoryReserved() {
        Product product = products.save(Product.create("Keyboard", 10, PRICE));
        OrderCreated order = newOrder(product.getId(), 3);

        sendOrderCreated(order);

        InventoryEvent result = awaitResult(order.orderId());
        assertThat(result).isEqualTo(new InventoryReserved(order.orderId(), product.getId(), 3, new BigDecimal("300.00")));
        assertThat(stockOf(product)).isEqualTo(7);
    }

    @Test
    void rejectsWhenOutOfStockWithoutChangingStock() {
        Product product = products.save(Product.create("Monitor", 1, PRICE));
        OrderCreated order = newOrder(product.getId(), 2);

        sendOrderCreated(order);

        InventoryEvent result = awaitResult(order.orderId());
        assertThat(result).isEqualTo(new InventoryRejected(order.orderId(), product.getId(), InventoryRejected.OUT_OF_STOCK));
        assertThat(stockOf(product)).isEqualTo(1);
    }

    @Test
    void rejectsUnknownProduct() {
        OrderCreated order = newOrder(UUID.randomUUID(), 1);

        sendOrderCreated(order);

        assertThat(awaitResult(order.orderId()))
                .isInstanceOfSatisfying(InventoryRejected.class,
                        r -> assertThat(r.reason()).isEqualTo(InventoryRejected.PRODUCT_NOT_FOUND));
    }

    /**
     * PHASE 2 (known issue): cùng 1 OrderCreated đến 2 lần → trừ kho 2 lần (10 → 6).
     * PHASE 3 (đã sửa): processed_events chặn lần 2 → trừ ĐÚNG 1 lần (10 → 8), chỉ 1 InventoryReserved.
     */
    @Test
    void duplicateOrderCreatedReservesOnlyOnce() {
        Product product = products.save(Product.create("Keyboard", 10, PRICE));
        OrderCreated order = newOrder(product.getId(), 2);
        EventEnvelope<OrderCreated> sameEnvelope = EventEnvelope.of(order.orderId().toString(), order);

        kafka.send(Topics.ORDER_EVENTS, sameEnvelope.aggregateId(), EventJson.write(sameEnvelope));
        kafka.send(Topics.ORDER_EVENTS, sameEnvelope.aggregateId(), EventJson.write(sameEnvelope));

        awaitResult(order.orderId());
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(6)).untilAsserted(() -> {
            assertThat(stockOf(product)).isEqualTo(8);
            assertThat(inventoryEvents.receivedWithKey(order.orderId().toString())).hasSize(1);
        });
    }

    /**
     * Nhiều đơn KHÁC nhau cho CÙNG 1 sản phẩm → rơi vào 3 partition → 3 thread trừ kho song song.
     * Không có @Version: lost update → tồn kho cuối > 100 - 12 (bán "lố" mà kho không giảm đủ).
     * Có @Version: xung đột → OptimisticLockException → retry → kết quả chính xác.
     */
    @Test
    void concurrentOrdersForSameProductNeverLoseUpdates() {
        Product product = products.save(Product.create("Hot item", 100, PRICE));
        List<OrderCreated> orders = IntStream.range(0, 12).mapToObj(i -> newOrder(product.getId(), 1)).toList();

        orders.forEach(this::sendOrderCreated);

        await().atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                assertThat(stockOf(product)).isEqualTo(100 - orders.size()));
        orders.forEach(o -> assertThat(awaitResult(o.orderId())).isInstanceOf(InventoryReserved.class));
    }

    /** Message hỏng → order.events.DLT (không retry), consumer vẫn xử lý message sau. */
    @Test
    void malformedMessageGoesToDltAndConsumerKeepsWorking() {
        String poisonKey = "poison-" + UUID.randomUUID();
        try (var dlt = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.ORDER_EVENTS + ".DLT")) {
            kafka.send(Topics.ORDER_EVENTS, poisonKey, "not-json-at-all");
            assertThat(dlt.awaitRecord(r -> poisonKey.equals(r.key())).value()).isEqualTo("not-json-at-all");
        }

        Product product = products.save(Product.create("Keyboard", 5, PRICE));
        OrderCreated order = newOrder(product.getId(), 1);
        sendOrderCreated(order);
        assertThat(awaitResult(order.orderId())).isInstanceOf(InventoryReserved.class);
    }

    /** Compensation: giữ hàng rồi đơn bị hủy → kho về như cũ. OrderCancelled đến 2 lần (kể cả KHÁC eventId) → hoàn đúng 1 lần. */
    @Test
    void cancelledOrderReleasesStockExactlyOnce() {
        Product product = products.save(Product.create("Keyboard", 10, PRICE));
        OrderCreated order = newOrder(product.getId(), 4);
        sendOrderCreated(order);
        awaitResult(order.orderId());
        assertThat(stockOf(product)).isEqualTo(6);

        var cancelled = new OrderCancelled(order.orderId(), order.customerId(), "PAYMENT_LIMIT_EXCEEDED");
        var envelope = EventEnvelope.of(order.orderId().toString(), cancelled);
        send(envelope);
        send(envelope);                                                        // trùng eventId
        send(EventEnvelope.of(order.orderId().toString(), cancelled));         // eventId mới, cùng nội dung

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(stockOf(product)).isEqualTo(10));
    }

    /** Hủy đến TRƯỚC OrderCreated (replay từ DLT) → không giữ hàng cho đơn đã chết. */
    @Test
    void orderCreatedAfterCancellationDoesNotReserve() {
        Product product = products.save(Product.create("Keyboard", 10, PRICE));
        OrderCreated order = newOrder(product.getId(), 4);

        send(EventEnvelope.of(order.orderId().toString(), new OrderCancelled(order.orderId(), order.customerId(), "TIMEOUT")));
        var late = EventEnvelope.of(order.orderId().toString(), order);
        send(late);

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = ?", Integer.class, late.eventId())).isEqualTo(1));
        assertThat(stockOf(product)).isEqualTo(10);
    }

    private void send(EventEnvelope<? extends OrderEvent> envelope) {
        kafka.send(Topics.ORDER_EVENTS, envelope.aggregateId(), EventJson.write(envelope));
    }

    private static OrderCreated newOrder(UUID productId, int quantity) {
        return new OrderCreated(UUID.randomUUID(), UUID.randomUUID(), productId, quantity);
    }

    private void sendOrderCreated(OrderCreated order) {
        String key = order.orderId().toString();
        kafka.send(Topics.ORDER_EVENTS, key, EventJson.write(EventEnvelope.of(key, order)));
    }

    private InventoryEvent awaitResult(UUID orderId) {
        var record = inventoryEvents.awaitRecord(r -> orderId.toString().equals(r.key()));
        return EventJson.readInventoryEvent(record.value()).payload();
    }

    private int stockOf(Product product) {
        return products.findById(product.getId()).orElseThrow().getAvailableQuantity();
    }
}
