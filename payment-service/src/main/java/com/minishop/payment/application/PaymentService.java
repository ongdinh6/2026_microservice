package com.minishop.payment.application;

import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCancelled;
import com.minishop.events.payment.PaymentCompleted;
import com.minishop.events.payment.PaymentFailed;
import com.minishop.payment.application.idempotency.ProcessedEvents;
import com.minishop.payment.domain.Payment;
import com.minishop.payment.domain.PaymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Thu tiền và hoàn tiền.
 *
 * <p>Hai event đầu vào đến từ 2 TOPIC khác nhau → có thể đến theo BẤT KỲ thứ tự nào:
 * <ul>
 *   <li>Reserved → Cancelled: thu tiền rồi hoàn lại.</li>
 *   <li>Cancelled → Reserved (đơn timeout trong lúc kho xử lý chậm): để lại "bia mộ" CANCELLED → KHÔNG thu.</li>
 * </ul>
 *
 * <p>⚠️ Giới hạn đã biết: "thu tiền" ở đây chỉ là ghi DB. Với ngân hàng thật, gọi API trong transaction là dual-write:
 * API thành công mà DB rollback → retry → thu 2 lần. Cần gửi kèm idempotency key (dùng orderId) để ngân hàng tự chống trùng.
 */
@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository payments;
    private final PaymentEventPublisher events;
    private final ProcessedEvents processedEvents;
    private final BigDecimal limit;

    public PaymentService(PaymentRepository payments, PaymentEventPublisher events, ProcessedEvents processedEvents,
                          @Value("${app.payment.limit}") BigDecimal limit) {
        this.payments = payments;
        this.events = events;
        this.processedEvents = processedEvents;
        this.limit = limit;
    }

    @Transactional
    public void onInventoryReserved(UUID eventId, InventoryReserved event) {
        if (event.amount() == null) {
            // Group mới + earliest = đọc lại lịch sử (Lab 04). Event trước Phase 6 không có amount;
            // đơn đó đã xong từ lâu → KHÔNG được thu tiền.
            log.warn("Ignore legacy InventoryReserved without amount orderId={}", event.orderId());
            return;
        }
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate InventoryReserved eventId={} orderId={} — skip (NOT charged again)", eventId, event.orderId());
            return;
        }
        Optional<Payment> existing = payments.findById(event.orderId());
        if (existing.isPresent()) {
            log.warn("Do not charge orderId={}: payment is already {}", event.orderId(), existing.get().getStatus());
            return;
        }

        Payment payment = payments.save(Payment.charge(event.orderId(), event.amount(), limit));
        if (payment.getStatus() == Payment.Status.COMPLETED) {
            log.info("Charged orderId={} amount={}", event.orderId(), event.amount());
            events.publish(new PaymentCompleted(event.orderId(), event.amount()));
        } else {
            log.info("Payment declined orderId={} amount={} limit={}", event.orderId(), event.amount(), limit);
            events.publish(new PaymentFailed(event.orderId(), PaymentFailed.LIMIT_EXCEEDED));
        }
    }

    /** Compensation: đơn bị hủy → hoàn tiền nếu đã thu. */
    @Transactional
    public void onOrderCancelled(UUID eventId, OrderCancelled event) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate OrderCancelled eventId={} orderId={} — skip (NOT refunded again)", eventId, event.orderId());
            return;
        }
        payments.findById(event.orderId()).ifPresentOrElse(payment -> {
            if (payment.refund()) {
                log.info("Refunded orderId={} amount={} reason={}", event.orderId(), payment.getAmount(), event.reason());
            }
        }, () -> payments.save(Payment.cancelledBeforeCharge(event.orderId())));
    }

    @Transactional(readOnly = true)
    public List<Payment> findAll() {
        return payments.findAll();
    }

    @Transactional(readOnly = true)
    public Optional<Payment> find(UUID orderId) {
        return payments.findById(orderId);
    }
}
