package com.minishop.payment.application;

import com.minishop.events.payment.PaymentEvent;

/** Port phát event — tầng application không biết Kafka/outbox. */
public interface PaymentEventPublisher {

    void publish(PaymentEvent event);
}
