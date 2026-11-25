package com.minishop.order.messaging;

import com.minishop.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Khai báo topic. Spring (KafkaAdmin) tạo topic khi app khởi động nếu CHƯA có; có rồi thì bỏ qua.
 * Broker đã tắt auto-create → không khai báo thì producer lỗi UNKNOWN_TOPIC_OR_PARTITION (Phase 0).
 *
 * <p>Khai báo cả topic mình PRODUCE lẫn topic mình CONSUME: nếu consumer subscribe topic chưa tồn tại,
 * nó chỉ phát hiện topic mới sau lần làm mới metadata (tới 5 phút) → service nào khởi động trước cũng chạy ngay.
 * Cấu hình giống hệt nhau (lấy từ {@link Topics}) nên khai báo trùng là vô hại.
 */
@Configuration
class KafkaTopicsConfig {

    @Bean
    NewTopic orderEventsTopic() {
        return TopicBuilder.name(Topics.ORDER_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(Topics.INVENTORY_EVENTS).partitions(Topics.PARTITIONS).replicas(1).build();
    }
}
