package com.minishop.inventory.messaging.outbox;

import com.minishop.events.EventEnvelope;
import com.minishop.events.EventJson;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** Ghi 1 event vào outbox. KHÔNG gửi Kafka — việc đó là của {@link OutboxRelay}. */
@Component
public class OutboxWriter {

    private final OutboxRepository repository;

    public OutboxWriter(OutboxRepository repository) {
        this.repository = repository;
    }

    /**
     * {@code MANDATORY}: BẮT BUỘC đang có transaction (của use case), không có → ném exception.
     * Đây chính là bảo đảm của Outbox: dòng outbox commit/rollback CÙNG với thay đổi nghiệp vụ.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void write(String topic, String aggregateType, EventEnvelope<?> envelope) {
        repository.save(new OutboxEvent(
                envelope.eventId(),
                aggregateType,
                envelope.aggregateId(),
                envelope.eventType(),
                topic,
                EventJson.write(envelope),
                envelope.correlationId()));
    }
}
