package com.minishop.order.application;

import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.order.domain.Order;
import com.minishop.order.domain.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

/**
 * Use case của đơn hàng. 1 method public = 1 use case = 1 transaction.
 *
 * <p>⚠️ PHASE 2 CỐ Ý LÀM "NGÂY THƠ": lưu DB rồi gửi Kafka trong cùng method (DUAL-WRITE).
 * DB và Kafka là 2 hệ thống riêng, không chung transaction → có thể lệch nhau:
 * <ul>
 *   <li>Gửi Kafka xong, sau đó DB rollback → "event ma": inventory giữ hàng cho đơn KHÔNG tồn tại.
 *       Tái hiện bằng {@code app.chaos.fail-after-publish=true} (docs/labs/02).</li>
 *   <li>DB commit xong, process chết trước khi Kafka gửi thật (send là bất đồng bộ) → mất event → đơn PENDING mãi.</li>
 * </ul>
 * Phase 3 sửa bằng Transactional Outbox.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final OrderEventPublisher events;
    private final boolean chaosFailAfterPublish;

    public OrderService(OrderRepository orders,
                        OrderEventPublisher events,
                        @Value("${app.chaos.fail-after-publish:false}") boolean chaosFailAfterPublish) {
        this.orders = orders;
        this.events = events;
        this.chaosFailAfterPublish = chaosFailAfterPublish;
    }

    @Transactional
    public Order create(CreateOrderCommand cmd) {
        Order order = orders.save(Order.create(cmd.customerId(), cmd.productId(), cmd.quantity()));
        log.info("Order created orderId={} productId={} quantity={}", order.getId(), order.getProductId(), order.getQuantity());

        events.publish(new OrderCreated(order.getId(), order.getCustomerId(), order.getProductId(), order.getQuantity()));

        if (chaosFailAfterPublish) {
            // CHỈ để học: mô phỏng lỗi xảy ra SAU khi đã gửi Kafka nhưng TRƯỚC khi DB commit.
            throw new IllegalStateException("CHAOS: failing after publish — DB will roll back, the event is already out");
        }
        return order;
    }

    @Transactional(readOnly = true)
    public Order get(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    /** Saga bước 2a: kho đã giữ hàng → xác nhận đơn. */
    @Transactional
    public void onInventoryReserved(UUID orderId) {
        findForSaga(orderId).ifPresent(order -> {
            if (!order.confirm()) {
                log.warn("Ignore InventoryReserved: orderId={} is {} (not PENDING) — duplicate or late event",
                        orderId, order.getStatus());
                return;
            }
            log.info("Order confirmed orderId={}", orderId);
            events.publish(new OrderConfirmed(order.getId(), order.getCustomerId()));
        });
    }

    /** Saga bước 2b: kho từ chối → hủy đơn (compensation ở phía order). */
    @Transactional
    public void onInventoryRejected(UUID orderId, String reason) {
        findForSaga(orderId).ifPresent(order -> {
            if (!order.cancel(reason)) {
                log.warn("Ignore InventoryRejected: orderId={} is {} (not PENDING) — duplicate or late event",
                        orderId, order.getStatus());
                return;
            }
            log.info("Order cancelled orderId={} reason={}", orderId, reason);
            events.publish(new OrderCancelled(order.getId(), order.getCustomerId(), reason));
        });
    }

    /**
     * Event nói về đơn KHÔNG có trong DB (vd: "event ma" do dual-write) → log + bỏ qua.
     * Không ném exception: retry bao nhiêu lần đơn đó cũng không tự xuất hiện.
     */
    private Optional<Order> findForSaga(UUID orderId) {
        Optional<Order> order = orders.findById(orderId);
        if (order.isEmpty()) {
            log.warn("Ignore inventory event for unknown orderId={}", orderId);
        }
        return order;
    }
}
