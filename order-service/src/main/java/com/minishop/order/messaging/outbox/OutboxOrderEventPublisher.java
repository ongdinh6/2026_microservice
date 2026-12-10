package com.minishop.order.messaging.outbox;

import com.minishop.events.EventEnvelope;
import com.minishop.events.Topics;
import com.minishop.events.order.OrderEvent;
import com.minishop.order.application.OrderEventPublisher;
import com.minishop.order.observability.Correlation;
import org.springframework.stereotype.Component;

/**
 * Phase 3: "publish" = GHI VÀO OUTBOX (cùng transaction với use case), không gọi Kafka.
 * Phase 2 dùng KafkaOrderEventPublisher gửi thẳng — đã xóa. OrderService KHÔNG phải sửa dòng nào
 * nhờ nó chỉ phụ thuộc interface {@link OrderEventPublisher} (lợi ích của port).
 */
@Component
class OutboxOrderEventPublisher implements OrderEventPublisher {

    private final OutboxWriter outbox;

    OutboxOrderEventPublisher(OutboxWriter outbox) {
        this.outbox = outbox;
    }

    @Override
    public void publish(OrderEvent event) {
        // KEY = orderId → cùng partition → đúng thứ tự (aggregateId của envelope được dùng làm Kafka key)
        // Phase 5: event mang theo correlationId của luồng hiện tại (HTTP request hoặc event đang xử lý)
        outbox.write(Topics.ORDER_EVENTS, "Order",
                EventEnvelope.of(event.orderId().toString(), event, Correlation.current()));
    }
}
