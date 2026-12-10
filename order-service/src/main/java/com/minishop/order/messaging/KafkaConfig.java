package com.minishop.order.messaging;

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

/**
 * Topic + xử lý lỗi cho consumer.
 *
 * <p>Topic: khai báo cả topic mình produce lẫn consume (consumer subscribe topic chưa tồn tại sẽ chỉ phát hiện
 * sau lần làm mới metadata — tới 5 phút), cộng DLT của topic mình CONSUME (mình là bên ghi vào DLT đó).
 */
@Configuration
class KafkaConfig {

    static final String DLT_SUFFIX = ".DLT";

    @Bean
    NewTopic orderEventsTopic() {
        return TopicBuilder.name(Topics.ORDER_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(Topics.INVENTORY_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentEventsTopic() {
        return TopicBuilder.name(Topics.PAYMENT_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic paymentEventsDltTopic() {
        return TopicBuilder.name(Topics.PAYMENT_EVENTS + DLT_SUFFIX).partitions(Topics.PARTITIONS).replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    /** DLT phải có số partition ≥ topic gốc: recoverer ghi message vào CÙNG số partition với bản gốc. */
    @Bean
    NewTopic inventoryEventsDltTopic() {
        return TopicBuilder.name(Topics.INVENTORY_EVENTS + DLT_SUFFIX).partitions(Topics.PARTITIONS).replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(Duration.ofDays(14).toMillis()))
                .build();
    }

    /**
     * Khi listener ném exception:
     * <ol>
     *   <li>Lỗi TẠM THỜI (DB timeout, deadlock, optimistic lock...): retry 3 lần, chờ 0.5s → 1s → 2s.
     *       Trong lúc chờ, partition đó tạm dừng (giữ đúng thứ tự); partition khác vẫn chạy.</li>
     *   <li>Hết 3 lần, hoặc lỗi VĨNH VIỄN (JSON hỏng, dữ liệu sai): gửi message sang {@code <topic>.DLT},
     *       commit offset, đi tiếp. Một message "độc" không bao giờ chặn cả partition.</li>
     * </ol>
     * Spring Boot tự gắn bean {@code CommonErrorHandler} này vào mọi {@code @KafkaListener}.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));

        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);

        var handler = new DefaultErrorHandler(recoverer, backOff);
        // Retry vô ích với các lỗi này → vào DLT ngay
        handler.addNotRetryableExceptions(
                EventJson.EventDecodingException.class,
                IllegalArgumentException.class,
                NullPointerException.class);
        return handler;
    }
}
