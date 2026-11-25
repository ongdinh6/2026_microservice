package com.minishop.order.application;

import com.minishop.events.order.OrderEvent;

/**
 * "Cổng ra" (port) để phát event. Tầng application chỉ biết interface này, KHÔNG biết Kafka.
 * Implementation Kafka nằm ở tầng messaging ({@code KafkaOrderEventPublisher}).
 * Lợi ích: test use case dễ (mock), Phase 3 đổi sang Outbox chỉ cần đổi implementation.
 */
public interface OrderEventPublisher {

    void publish(OrderEvent event);
}
