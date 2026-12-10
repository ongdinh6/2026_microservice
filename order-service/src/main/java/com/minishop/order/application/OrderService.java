package com.minishop.order.application;

import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.events.order.OrderCreated;
import com.minishop.order.application.idempotency.ProcessedEvents;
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
 * <p>PHASE 3: {@code events.publish(...)} giờ GHI VÀO OUTBOX (cùng transaction) thay vì gửi Kafka trực tiếp.
 * Đơn hàng và event được commit CÙNG NHAU hoặc rollback CÙNG NHAU → hết "event ma", hết mất event.
 */
@Service
public class OrderService {

    /** cancelReason khi saga không kết thúc đúng hạn. */
    public static final String TIMEOUT = "TIMEOUT";

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orders;
    private final OrderEventPublisher events;
    private final ProcessedEvents processedEvents;
    private final boolean chaosFailAfterPublish;

    public OrderService(OrderRepository orders,
                        OrderEventPublisher events,
                        ProcessedEvents processedEvents,
                        @Value("${app.chaos.fail-after-publish:false}") boolean chaosFailAfterPublish) {
        this.orders = orders;
        this.events = events;
        this.processedEvents = processedEvents;
        this.chaosFailAfterPublish = chaosFailAfterPublish;
    }

    @Transactional
    public Order create(CreateOrderCommand cmd) {
        Order order = orders.save(Order.create(cmd.customerId(), cmd.productId(), cmd.quantity()));
        events.publish(new OrderCreated(order.getId(), order.getCustomerId(), order.getProductId(), order.getQuantity()));

        if (chaosFailAfterPublish) {
            // Lab 03: chạy lại thí nghiệm "event ma" của Lab 02. Giờ rollback xóa luôn dòng outbox → không có event ma.
            throw new IllegalStateException("CHAOS: failing after publish — order AND outbox row roll back together");
        }
        log.info("Order created orderId={} productId={} quantity={}", order.getId(), order.getProductId(), order.getQuantity());
        return order;
    }

    @Transactional(readOnly = true)
    public Order get(UUID orderId) {
        return orders.findById(orderId).orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    /** Saga thành công: đã thu tiền (⇒ chắc chắn đã giữ hàng) → xác nhận đơn. */
    @Transactional
    public void onPaymentCompleted(UUID eventId, UUID orderId) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate PaymentCompleted eventId={} orderId={} — skip", eventId, orderId);
            return;
        }
        findForSaga(orderId).ifPresent(order -> {
            if (!order.confirm()) {
                // Tiền về SAU khi đơn đã hủy vì timeout. Không cần làm gì ở đây: OrderCancelled đã phát
                // → payment-service nhận được và hoàn tiền, inventory-service hoàn kho.
                log.warn("Ignore PaymentCompleted: orderId={} is {} (not PENDING)", orderId, order.getStatus());
                return;
            }
            log.info("Order confirmed orderId={}", orderId);
            events.publish(new OrderConfirmed(order.getId(), order.getCustomerId()));
        });
    }

    /** Saga thất bại: kho từ chối hoặc không thu được tiền → hủy đơn. */
    @Transactional
    public void onStepFailed(UUID eventId, UUID orderId, String reason) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate failure event eventId={} orderId={} — skip", eventId, orderId);
            return;
        }
        findForSaga(orderId).ifPresent(order -> cancel(order, reason));
    }

    /**
     * Saga timeout. Đọc lại đơn trong transaction này: giữa lúc job liệt kê và lúc tới đây, đơn có thể vừa được xử lý.
     * Nếu PaymentCompleted commit xen vào giữa, {@code @Version} làm 1 trong 2 bên thất bại — không bao giờ cả hai cùng thắng.
     */
    @Transactional
    public void cancelTimedOut(UUID orderId) {
        findForSaga(orderId).ifPresent(order -> cancel(order, TIMEOUT));
    }

    /** OrderCancelled là tín hiệu COMPENSATION: inventory hoàn kho, payment hoàn tiền, notification báo khách. */
    private void cancel(Order order, String reason) {
        if (!order.cancel(reason)) {
            log.warn("Ignore cancel reason={}: orderId={} is {} (not PENDING)", reason, order.getId(), order.getStatus());
            return;
        }
        log.info("Order cancelled orderId={} reason={}", order.getId(), reason);
        events.publish(new OrderCancelled(order.getId(), order.getCustomerId(), reason));
    }

    /** Event cho đơn không có trong DB → log + bỏ qua (retry không làm đơn xuất hiện). */
    private Optional<Order> findForSaga(UUID orderId) {
        Optional<Order> order = orders.findById(orderId);
        if (order.isEmpty()) {
            log.warn("Ignore event for unknown orderId={}", orderId);
        }
        return order;
    }
}
