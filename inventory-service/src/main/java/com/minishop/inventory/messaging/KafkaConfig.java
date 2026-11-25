package com.minishop.inventory.messaging;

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
    NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(Topics.INVENTORY_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic orderEventsTopic() {
        return TopicBuilder.name(Topics.ORDER_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    /** inventory-service CONSUME order.events → nó là bên ghi vào order.events.DLT. */
    @Bean
    NewTopic orderEventsDltTopic() {
        return TopicBuilder.name(Topics.ORDER_EVENTS + DLT_SUFFIX).partitions(Topics.PARTITIONS).replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    /**
     * Retry 3 lần (0.5s → 1s → 2s) rồi DLT. ObjectOptimisticLockingFailureException (2 thread cùng trừ kho
     * 1 sản phẩm) là lỗi TẠM THỜI → được retry → lần sau đọc tồn kho mới nhất.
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
