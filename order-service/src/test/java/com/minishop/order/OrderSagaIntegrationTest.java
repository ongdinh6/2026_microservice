package com.minishop.order;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryEvent;
import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.events.payment.PaymentCompleted;
import com.minishop.events.payment.PaymentEvent;
import com.minishop.events.payment.PaymentFailed;
import com.minishop.order.application.CreateOrderCommand;
import com.minishop.order.application.OrderService;
import com.minishop.order.application.PendingOrderTimeoutJob;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Saga phía order-service với Kafka + Postgres thật:
 * order-service ghi outbox → relay publish → (test đóng vai inventory-service) → order-service cập nhật trạng thái.
 */
@SpringBootTest
@Import({TestcontainersConfiguration.class, KafkaTestcontainersConfiguration.class})
@Testcontainers(disabledWithoutDocker = true)
class OrderSagaIntegrationTest {

    @Autowired OrderService orderService;
    @Autowired OrderRepository orders;
    @Autowired PendingOrderTimeoutJob timeoutJob;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;
    @Autowired JdbcTemplate jdbc;
    @Autowired TransactionTemplate tx;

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
    void paymentCompletedConfirmsOrderAndPublishesOrderConfirmed() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();

        sendPaymentEvent(EventEnvelope.of(key, new PaymentCompleted(order.getId(), BigDecimal.TEN)));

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

    /**
     * Event TRÙNG thật sự (cùng eventId — ví dụ outbox gửi lại sau crash): processed_events chặn lần 2.
     * Kết quả: đúng 1 dòng processed_events và đúng 1 OrderConfirmed.
     */
    @Test
    void duplicatePaymentEventIsProcessedOnce() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();
        var sameEnvelope = EventEnvelope.of(key, new PaymentCompleted(order.getId(), BigDecimal.TEN));

        sendPaymentEvent(sameEnvelope);
        sendPaymentEvent(sameEnvelope);

        awaitStatus(order.getId(), OrderStatus.CONFIRMED);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(6)).untilAsserted(() -> {
            assertThat(jdbc.queryForObject("SELECT count(*) FROM processed_events WHERE event_id = ?",
                    Integer.class, sameEnvelope.eventId())).isEqualTo(1);
            assertThat(orderEvents.receivedWithKey(key))
                    .filteredOn(r -> EventJson.readOrderEvent(r.value()).eventType().equals("OrderConfirmed"))
                    .hasSize(1);
        });
    }

    /**
     * Bài học Lab 02 — "event ma" — KHÔNG còn xảy ra: lỗi sau khi publish → rollback xóa CẢ đơn LẪN dòng outbox
     * → không có gì được gửi lên Kafka.
     */
    @Test
    void failureAfterPublishLeavesNoOrderAndNoEvent() {
        var holder = new java.util.concurrent.atomic.AtomicReference<UUID>();

        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 5));
            holder.set(order.getId());
            throw new IllegalStateException("simulated failure after publish");
        })).hasMessageContaining("simulated failure");

        UUID ghostId = holder.get();
        assertThat(orders.findById(ghostId)).isEmpty();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_events WHERE aggregate_id = ?",
                Integer.class, ghostId.toString())).isZero();
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(4)).untilAsserted(() ->
                assertThat(orderEvents.receivedWithKey(ghostId.toString())).isEmpty());
    }

    /**
     * Phase 5: correlationId của luồng hiện tại (MDC) → vào envelope → cột outbox → Kafka header.
     * Đi qua được Outbox (nơi trace tự động bị đứt) vì nằm TRONG event.
     */
    @Test
    void correlationIdTravelsThroughOutboxToKafka() {
        Order order;
        try (var ignored = com.minishop.order.observability.Correlation.bind("it-cid-001")) {
            order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        }
        String key = order.getId().toString();

        ConsumerRecord<String, String> record = orderEvents.awaitRecord(r -> key.equals(r.key()));

        assertThat(EventJson.readOrderEvent(record.value()).correlationId()).isEqualTo("it-cid-001");
        assertThat(record.headers().lastHeader("correlationId").value()).asString().isEqualTo("it-cid-001");
        assertThat(jdbc.queryForObject("SELECT correlation_id FROM outbox_events WHERE aggregate_id = ?",
                String.class, key)).isEqualTo("it-cid-001");
    }

    /** Outbox: sau khi relay gửi thành công, dòng outbox chuyển SENT. */
    @Test
    void outboxRowsBecomeSentAfterRelay() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(jdbc.queryForObject("SELECT status FROM outbox_events WHERE aggregate_id = ?",
                        String.class, order.getId().toString())).isEqualTo("SENT"));
    }

    /** Message hỏng → DLT ngay (không retry), consumer vẫn xử lý tiếp message sau. */
    @Test
    void malformedMessageGoesToDltAndConsumerKeepsWorking() {
        String poisonKey = "poison-" + UUID.randomUUID();
        try (var dlt = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.INVENTORY_EVENTS + ".DLT")) {
            kafka.send(Topics.INVENTORY_EVENTS, poisonKey, "{ this is not json");

            var dead = dlt.awaitRecord(r -> poisonKey.equals(r.key()));
            assertThat(dead.value()).isEqualTo("{ this is not json");
            // Spring ghi lý do vào header kafka_dlt-exception-* (fqcn, cause-fqcn, message, stacktrace)
            String dltInfo = java.util.stream.StreamSupport.stream(dead.headers().spliterator(), false)
                    .filter(h -> h.key().startsWith("kafka_dlt-exception"))
                    .map(h -> new String(h.value()))
                    .collect(java.util.stream.Collectors.joining(" | "));
            assertThat(dltInfo).contains("EventDecodingException");
        }

        // Partition không bị chặn: message hợp lệ tiếp theo vẫn được xử lý
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        sendInventoryEvent(order.getId().toString(),
                new InventoryRejected(order.getId(), order.getProductId(), InventoryRejected.OUT_OF_STOCK));
        awaitStatus(order.getId(), OrderStatus.CANCELLED);
    }

    /** Thanh toán lỗi → CANCELLED + OrderCancelled (tín hiệu để inventory hoàn kho). */
    @Test
    void paymentFailedCancelsOrder() {
        Order order = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        String key = order.getId().toString();

        sendPaymentEvent(EventEnvelope.of(key, new PaymentFailed(order.getId(), PaymentFailed.LIMIT_EXCEEDED)));

        awaitStatus(order.getId(), OrderStatus.CANCELLED);
        orderEvents.awaitRecord(r -> key.equals(r.key())
                && EventJson.readOrderEvent(r.value()).payload() instanceof OrderCancelled c
                && c.reason().equals(PaymentFailed.LIMIT_EXCEEDED));
    }

    /** Chỉ đơn PENDING quá hạn bị hủy; đơn mới thì không. PaymentCompleted đến muộn không "hồi sinh" được đơn. */
    @Test
    void staleOrderTimesOutAndLatePaymentCannotReviveIt() {
        Order stale = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        Order fresh = orderService.create(new CreateOrderCommand(UUID.randomUUID(), UUID.randomUUID(), 1));
        jdbc.update("UPDATE orders SET created_at = now() - interval '10 minutes' WHERE id = ?", stale.getId());

        timeoutJob.cancelStaleOrders();

        assertThat(orders.findById(stale.getId()).orElseThrow().getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(orders.findById(stale.getId()).orElseThrow().getCancelReason()).isEqualTo("TIMEOUT");
        assertThat(orders.findById(fresh.getId()).orElseThrow().getStatus()).isEqualTo(OrderStatus.PENDING);

        String key = stale.getId().toString();
        var cancelled = orderEvents.awaitRecord(r -> key.equals(r.key())
                && EventJson.readOrderEvent(r.value()).payload() instanceof OrderCancelled);
        assertThat(EventJson.readOrderEvent(cancelled.value()).correlationId()).isEqualTo("timeout-" + key);

        var late = EventEnvelope.of(key, new PaymentCompleted(stale.getId(), BigDecimal.TEN));
        sendPaymentEvent(late);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM processed_events WHERE event_id = ?", Integer.class, late.eventId())).isEqualTo(1));
        assertThat(orders.findById(stale.getId()).orElseThrow().getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }

    private void sendPaymentEvent(EventEnvelope<? extends PaymentEvent> envelope) {
        kafka.send(Topics.PAYMENT_EVENTS, envelope.aggregateId(), EventJson.write(envelope));
    }

    private void sendInventoryEvent(String key, InventoryEvent event) {
        kafka.send(Topics.INVENTORY_EVENTS, key, EventJson.write(EventEnvelope.of(key, event)));
    }

    private void awaitStatus(UUID orderId, OrderStatus expected) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(orders.findById(orderId).orElseThrow().getStatus()).isEqualTo(expected));
    }
}
