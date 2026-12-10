package com.minishop.payment.messaging.outbox;

import com.minishop.events.EventEnvelope;
import com.minishop.events.Topics;
import com.minishop.events.payment.PaymentEvent;
import com.minishop.payment.application.PaymentEventPublisher;
import com.minishop.payment.observability.Correlation;
import org.springframework.stereotype.Component;

/** "Publish" = ghi vào outbox trong transaction của use case. KEY = orderId. */
@Component
class OutboxPaymentEventPublisher implements PaymentEventPublisher {

    private final OutboxWriter outbox;

    OutboxPaymentEventPublisher(OutboxWriter outbox) {
        this.outbox = outbox;
    }

    @Override
    public void publish(PaymentEvent event) {
        outbox.write(Topics.PAYMENT_EVENTS, "Payment",
                EventEnvelope.of(event.orderId().toString(), event, Correlation.current()));
    }
}
