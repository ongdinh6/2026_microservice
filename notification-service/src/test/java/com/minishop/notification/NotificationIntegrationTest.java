package com.minishop.notification;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.events.order.OrderEvent;
import com.minishop.notification.domain.Notification;
import com.minishop.notification.domain.NotificationRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class NotificationIntegrationTest {

    @Autowired NotificationRepository notifications;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired KafkaContainer kafkaContainer;

    @Test
    void orderConfirmedCreatesNotification() {
        UUID orderId = UUID.randomUUID();
        send(EventEnvelope.of(orderId.toString(), new OrderConfirmed(orderId, UUID.randomUUID())));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(notifications.findByOrderIdOrderByCreatedAt(orderId))
                        .singleElement()
                        .extracting(Notification::getType).isEqualTo(Notification.Type.ORDER_CONFIRMED));
    }

    @Test
    void orderCancelledCreatesNotificationWithReason() {
        UUID orderId = UUID.randomUUID();
        send(EventEnvelope.of(orderId.toString(), new OrderCancelled(orderId, UUID.randomUUID(), "OUT_OF_STOCK")));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(notifications.findByOrderIdOrderByCreatedAt(orderId))
                        .singleElement()
                        .satisfies(n -> assertThat(n.getMessage()).contains("hết hàng")));
    }

    /** Khách KHÔNG được nhận 2 thông báo cho cùng 1 event. */
    @Test
    void duplicateEventNotifiesOnce() {
        UUID orderId = UUID.randomUUID();
        EventEnvelope<OrderEvent> same = EventEnvelope.of(orderId.toString(), new OrderConfirmed(orderId, UUID.randomUUID()));

        send(same);
        send(same);

        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(notifications.findByOrderIdOrderByCreatedAt(orderId)).hasSize(1));
    }

    /** OrderCreated không phải lý do để báo khách → bỏ qua. */
    @Test
    void orderCreatedIsIgnored() {
        UUID orderId = UUID.randomUUID();
        UUID marker = UUID.randomUUID();
        send(EventEnvelope.of(orderId.toString(), new OrderCreated(orderId, UUID.randomUUID(), UUID.randomUUID(), 1)));
        // Gửi 1 event "đánh dấu" sau đó, CÙNG key → cùng partition → xử lý sau OrderCreated
        send(EventEnvelope.of(orderId.toString(), new OrderConfirmed(orderId, marker)));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(notifications.findByOrderIdOrderByCreatedAt(orderId))
                        .singleElement()
                        .extracting(Notification::getCustomerId).isEqualTo(marker));
    }

    /** Message hỏng → order.events.DLT, có header cho biết group nào đã thất bại. */
    @Test
    void malformedMessageGoesToDltTaggedWithConsumerGroup() {
        String key = "poison-" + UUID.randomUUID();
        try (var dlt = new KafkaTestConsumer(kafkaContainer.getBootstrapServers(), Topics.ORDER_EVENTS + ".DLT")) {
            kafka.send(Topics.ORDER_EVENTS, key, "garbage");

            var dead = dlt.awaitRecord(r -> key.equals(r.key()));
            assertThat(new String(dead.headers().lastHeader("kafka_dlt-original-consumer-group").value(), UTF_8))
                    .isEqualTo("notification-service");
        }
    }

    private void send(EventEnvelope<? extends OrderEvent> envelope) {
        kafka.send(Topics.ORDER_EVENTS, envelope.aggregateId(), EventJson.write(envelope));
    }
}
