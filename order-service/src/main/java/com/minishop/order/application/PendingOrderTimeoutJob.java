package com.minishop.order.application;

import com.minishop.order.domain.OrderRepository;
import com.minishop.order.observability.Correlation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Saga timeout: choreography không có "nhạc trưởng" → không ai tự nhận ra một saga bị kẹt
 * (inventory/payment chết lâu, message rơi vào DLT). order-service sở hữu vòng đời đơn nên nó canh giờ.
 *
 * <p>Class riêng (không nằm trong OrderService) để lời gọi {@code cancelTimedOut} đi QUA proxy của Spring
 * → mỗi đơn 1 transaction: 1 đơn lỗi không làm rollback các đơn khác.
 * Chạy nhiều instance vẫn đúng: 2 instance cùng hủy 1 đơn → {@code @Version} cho đúng 1 bên thắng.
 */
@Component
public class PendingOrderTimeoutJob {

    private static final Logger log = LoggerFactory.getLogger(PendingOrderTimeoutJob.class);
    private static final int BATCH = 100;

    private final OrderRepository orders;
    private final OrderService orderService;
    private final Duration timeout;

    public PendingOrderTimeoutJob(OrderRepository orders, OrderService orderService,
                                  @Value("${app.saga.timeout:5m}") Duration timeout) {
        this.orders = orders;
        this.orderService = orderService;
        this.timeout = timeout;
    }

    @Scheduled(fixedDelayString = "${app.saga.check-interval-ms:30000}")
    public void cancelStaleOrders() {
        for (UUID orderId : orders.findPendingIdsCreatedBefore(Instant.now().minus(timeout), Limit.of(BATCH))) {
            // Không có request gốc → tự đặt correlationId để lần theo được compensation qua các service
            try (Correlation.Scope ignored = Correlation.bind("timeout-" + orderId)) {
                orderService.cancelTimedOut(orderId);
            } catch (RuntimeException ex) {
                // Vd OptimisticLockingFailure: đơn vừa được xử lý ở thread/instance khác. Lần quét sau sẽ xem lại.
                log.warn("Cannot time out orderId={} now: {}", orderId, ex.toString());
            }
        }
    }
}
