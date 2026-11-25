package com.minishop.inventory;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCreated;
import com.minishop.inventory.domain.Product;
import com.minishop.inventory.domain.ProductRepository;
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
 * Saga phía inventory-service: test đóng vai order-service gửi OrderCreated, quan sát inventory.events.
 * Mỗi test tạo sản phẩm RIÊNG → không ảnh hưởng nhau và không phụ thuộc dữ liệu seed.
 */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class InventoryIntegrationTest {

    @Autowired ProductRepository products;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;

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
        Product product = products.save(Product.create("Keyboard", 10));
        OrderCreated order = newOrder(product.getId(), 3);

        sendOrderCreated(order);

        InventoryEvent result = awaitResult(order.orderId());
        assertThat(result).isEqualTo(new InventoryReserved(order.orderId(), product.getId(), 3));
        assertThat(stockOf(product)).isEqualTo(7);
    }

    @Test
    void rejectsWhenOutOfStockWithoutChangingStock() {
        Product product = products.save(Product.create("Monitor", 1));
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
     * ⚠️ KNOWN ISSUE — PHASE 2: consumer CHƯA idempotent.
     * Cùng 1 OrderCreated (cùng eventId) đến 2 lần → kho bị trừ 2 LẦN (10 → 6 thay vì 8).
     * Trong thực tế điều này xảy ra khi rebalance / consumer crash trước khi commit offset (Lab 01, B5).
     * PHASE 3: thêm bảng processed_events → sửa test này thành "trừ đúng 1 lần".
     */
    @Test
    void knownIssuePhase2_duplicateOrderCreatedReservesTwice() {
        Product product = products.save(Product.create("Keyboard", 10));
        OrderCreated order = newOrder(product.getId(), 2);
        EventEnvelope<OrderCreated> sameEnvelope = EventEnvelope.of(order.orderId().toString(), order);

        kafka.send(Topics.ORDER_EVENTS, sameEnvelope.aggregateId(), EventJson.write(sameEnvelope));
        kafka.send(Topics.ORDER_EVENTS, sameEnvelope.aggregateId(), EventJson.write(sameEnvelope));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(stockOf(product)).isEqualTo(6));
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
