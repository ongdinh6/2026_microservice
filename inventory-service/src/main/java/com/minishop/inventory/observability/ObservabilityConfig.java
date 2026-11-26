package com.minishop.inventory.observability;

import io.micrometer.observation.ObservationPredicate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.support.ScheduledTaskObservationContext;

@Configuration
class ObservabilityConfig {

    /**
     * Không tạo span cho các lần chạy {@code @Scheduled} (OutboxRelay quét mỗi 500ms).
     * Nếu không: Zipkin ngập trace rỗng ~2 trace/giây/service dù không có gì để gửi.
     * Hệ quả tốt: mỗi lần relay gửi Kafka trở thành GỐC của 1 trace → nối tiếp sang consumer qua header traceparent.
     */
    @Bean
    ObservationPredicate skipScheduledTaskObservations() {
        return (name, context) -> !(context instanceof ScheduledTaskObservationContext);
    }
}
