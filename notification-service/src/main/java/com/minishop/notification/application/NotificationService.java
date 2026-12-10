package com.minishop.notification.application;

import com.minishop.events.order.OrderCancelled;
import com.minishop.events.order.OrderConfirmed;
import com.minishop.notification.application.idempotency.ProcessedEvents;
import com.minishop.notification.domain.Notification;
import com.minishop.notification.domain.NotificationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

/**
 * Gửi thông báo cho khách.
 *
 * <p>Idempotency đặc biệt quan trọng ở đây: thông báo là hiệu ứng ra THẾ GIỚI BÊN NGOÀI.
 * Trừ kho 2 lần còn sửa được trong DB; gửi khách 2 email "đơn đã xác nhận" thì không rút lại được.
 *
 * <p>⚠️ Giới hạn đã biết: "gửi" ở đây là ghi log TRONG transaction. Với email thật, gửi xong mà transaction
 * rollback → email đã đi nhưng processed_events không lưu → retry gửi lại. Cách làm thật: lưu notification
 * trạng thái PENDING (outbox cho email) rồi 1 tiến trình khác gửi — đúng ý tưởng Outbox của Phase 3.
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notifications;
    private final ProcessedEvents processedEvents;

    public NotificationService(NotificationRepository notifications, ProcessedEvents processedEvents) {
        this.notifications = notifications;
        this.processedEvents = processedEvents;
    }

    @Transactional
    public void onOrderConfirmed(UUID eventId, OrderConfirmed event) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate OrderConfirmed eventId={} orderId={} — skip (customer NOT notified twice)", eventId, event.orderId());
            return;
        }
        send(notifications.save(Notification.orderConfirmed(event.orderId(), event.customerId())));
    }

    @Transactional
    public void onOrderCancelled(UUID eventId, OrderCancelled event) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate OrderCancelled eventId={} orderId={} — skip", eventId, event.orderId());
            return;
        }
        send(notifications.save(Notification.orderCancelled(event.orderId(), event.customerId(), event.reason())));
    }

    @Transactional(readOnly = true)
    public List<Notification> findByOrder(UUID orderId) {
        return notifications.findByOrderIdOrderByCreatedAt(orderId);
    }

    @Transactional(readOnly = true)
    public List<Notification> latest() {
        return notifications.findTop50ByOrderByCreatedAtDesc();
    }

    /** Giả lập gửi email/SMS. */
    private void send(Notification n) {
        log.info("📧 NOTIFY customer={} [{}] {}", n.getCustomerId(), n.getType(), n.getMessage());
    }
}
