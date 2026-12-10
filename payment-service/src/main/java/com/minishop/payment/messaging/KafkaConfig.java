package com.minishop.payment.messaging;

import com.minishop.events.EventJson;
import com.minishop.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

import java.time.Duration;

/** Topic + retry/DLT. Giải thích chi tiết: xem KafkaConfig của order-service (cùng cấu hình). */
@Configuration
class KafkaConfig {

    static final String DLT_SUFFIX = ".DLT";

    @Bean
    NewTopic paymentEventsTopic() {
        return topic(Topics.PAYMENT_EVENTS);
    }

    @Bean
    NewTopic inventoryEventsTopic() {
        return topic(Topics.INVENTORY_EVENTS);
    }

    @Bean
    NewTopic orderEventsTopic() {
        return topic(Topics.ORDER_EVENTS);
    }

    @Bean
    NewTopic inventoryEventsDltTopic() {
        return dlt(Topics.INVENTORY_EVENTS);
    }

    @Bean
    NewTopic orderEventsDltTopic() {
        return dlt(Topics.ORDER_EVENTS);
    }

    private static NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    private static NewTopic dlt(String topic) {
        return TopicBuilder.name(topic + DLT_SUFFIX).partitions(Topics.PARTITIONS).replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    /**
     * Retry 3 lần (0.5s → 1s → 2s) rồi DLT. Retry ở đây còn giải quyết TRANH CHẤP: "thu tiền" và "hủy đơn" đến từ
     * 2 topic, chạy ở 2 thread. Cùng chèn 1 dòng payments → 1 bên vi phạm khóa chính → rollback → retry → thấy kết quả bên kia.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(
                EventJson.EventDecodingException.class,
                IllegalArgumentException.class,     // vd: quantity <= 0 — dữ liệu sai, retry vô ích
                NullPointerException.class);
        return handler;
    }
}
