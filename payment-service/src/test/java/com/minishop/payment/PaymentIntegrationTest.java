package com.minishop.payment;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.payment.PaymentCompleted;
import com.minishop.events.payment.PaymentEvent;
import com.minishop.events.payment.PaymentFailed;
import com.minishop.payment.domain.Payment;
import com.minishop.payment.domain.PaymentRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Hạn mức trong application.yml: 10.000.000. */
@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class PaymentIntegrationTest {

    @Autowired PaymentRepository payments;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;

    KafkaTestConsumer paymentEvents;

    @BeforeEach
    void setUp() {
        paymentEvents = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.PAYMENT_EVENTS);
    }

    @AfterEach
    void tearDown() {
        paymentEvents.close();
    }

    @Test
    void chargesAndPublishesPaymentCompleted() {
        UUID orderId = UUID.randomUUID();
        reserved(orderId, "1500000.00");

        assertThat(awaitResult(orderId)).isEqualTo(new PaymentCompleted(orderId, new BigDecimal("1500000.00")));
        assertThat(statusOf(orderId)).isEqualTo(Payment.Status.COMPLETED);
    }

    @Test
    void declinesOverLimit() {
        UUID orderId = UUID.randomUUID();
        reserved(orderId, "10000000.01");

        assertThat(awaitResult(orderId)).isEqualTo(new PaymentFailed(orderId, PaymentFailed.LIMIT_EXCEEDED));
        assertThat(statusOf(orderId)).isEqualTo(Payment.Status.FAILED);
    }

    /** Trùng eventId VÀ event mới cho cùng đơn (eventId khác) → vẫn chỉ thu 1 lần. */
    @Test
    void neverChargesAnOrderTwice() {
        UUID orderId = UUID.randomUUID();
        var same = EventEnvelope.of(orderId.toString(), new InventoryReserved(orderId, UUID.randomUUID(), 1, BigDecimal.TEN));
        send(Topics.INVENTORY_EVENTS, same);
        send(Topics.INVENTORY_EVENTS, same);
        reserved(orderId, "10.00");

        awaitResult(orderId);
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(8)).untilAsserted(() ->
                assertThat(paymentEvents.receivedWithKey(orderId.toString())).hasSize(1));
    }

    /** Compensation: đã thu tiền, đơn bị hủy (timeout) → hoàn tiền. */
    @Test
    void refundsWhenOrderIsCancelledAfterCharge() {
        UUID orderId = UUID.randomUUID();
        reserved(orderId, "100.00");
        awaitResult(orderId);

        cancelled(orderId);

        awaitStatus(orderId, Payment.Status.REFUNDED);
    }

    /** Hai topic không có thứ tự: hủy đến TRƯỚC lệnh thu → không được thu. */
    @Test
    void doesNotChargeWhenCancellationArrivesFirst() {
        UUID orderId = UUID.randomUUID();
        cancelled(orderId);
        awaitStatus(orderId, Payment.Status.CANCELLED);

        reserved(orderId, "100.00");

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            assertThat(statusOf(orderId)).isEqualTo(Payment.Status.CANCELLED);
            assertThat(paymentEvents.receivedWithKey(orderId.toString())).isEmpty();
        });
    }

    /**
     * Thu và hủy GẦN NHƯ CÙNG LÚC: nhiều đơn, 2 topic, nhiều thread. Bên nào thắng cũng được,
     * miễn không đơn nào kết thúc ở COMPLETED (khách mất tiền cho đơn đã hủy).
     */
    @Test
    void concurrentChargeAndCancelNeverLeavesMoneyCharged() {
        List<UUID> orderIds = Stream.generate(UUID::randomUUID).limit(20).toList();

        orderIds.forEach(id -> {
            reserved(id, "100.00");
            cancelled(id);
        });

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(orderIds).allSatisfy(id ->
                assertThat(payments.findById(id)).get().extracting(Payment::getStatus)
                        .isIn(Payment.Status.REFUNDED, Payment.Status.CANCELLED)));
    }

    /** Event ghi từ trước Phase 6 (không có amount): group mới đọc lại lịch sử nhưng KHÔNG được thu tiền đơn cũ. */
    @Test
    void legacyEventWithoutAmountIsNotCharged() {
        UUID orderId = UUID.randomUUID();
        send(Topics.INVENTORY_EVENTS, EventEnvelope.of(orderId.toString(),
                new InventoryReserved(orderId, UUID.randomUUID(), 1, null)));
        // Cùng key → cùng partition → xử lý SAU event cũ: khi có kết quả này thì event cũ chắc chắn đã qua
        reserved(orderId, "1.00");

        assertThat(awaitResult(orderId)).isEqualTo(new PaymentCompleted(orderId, new BigDecimal("1.00")));
        assertThat(paymentEvents.receivedWithKey(orderId.toString())).hasSize(1);
    }

    private void reserved(UUID orderId, String amount) {
        send(Topics.INVENTORY_EVENTS, EventEnvelope.of(orderId.toString(),
                new InventoryReserved(orderId, UUID.randomUUID(), 1, new BigDecimal(amount))));
    }

    private void cancelled(UUID orderId) {
        send(Topics.ORDER_EVENTS, EventEnvelope.of(orderId.toString(), new OrderCancelled(orderId, UUID.randomUUID(), "TIMEOUT")));
    }

    private void send(String topic, EventEnvelope<?> envelope) {
        kafka.send(topic, envelope.aggregateId(), EventJson.write(envelope));
    }

    private PaymentEvent awaitResult(UUID orderId) {
        var record = paymentEvents.awaitRecord(r -> orderId.toString().equals(r.key()));
        return EventJson.readPaymentEvent(record.value()).payload();
    }

    private Payment.Status statusOf(UUID orderId) {
        return payments.findById(orderId).orElseThrow().getStatus();
    }

    private void awaitStatus(UUID orderId, Payment.Status expected) {
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(payments.findById(orderId)).get().extracting(Payment::getStatus).isEqualTo(expected));
    }
}
