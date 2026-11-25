package com.minishop.inventory.application;

import com.minishop.events.inventory.InventoryRejected;
import com.minishop.events.inventory.InventoryReserved;
import com.minishop.events.order.OrderCreated;
import com.minishop.inventory.application.idempotency.ProcessedEvents;
import com.minishop.inventory.domain.Product;
import com.minishop.inventory.domain.ProductRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Use case của kho.
 *
 * <p>PHASE 3 — trong MỘT transaction:
 * <ol>
 *   <li>Ghi nhận eventId vào processed_events (trùng → dừng): <b>idempotent</b>.</li>
 *   <li>Trừ kho (có {@code @Version}): <b>không lost update</b>.</li>
 *   <li>Ghi InventoryReserved/Rejected vào outbox: <b>không dual-write</b>.</li>
 * </ol>
 * Lỗi ở bất kỳ bước nào → rollback CẢ BA → retry làm lại từ đầu, sạch sẽ.
 */
@Service
public class InventoryService {

    private static final Logger log = LoggerFactory.getLogger(InventoryService.class);

    private final ProductRepository products;
    private final InventoryEventPublisher events;
    private final ProcessedEvents processedEvents;

    public InventoryService(ProductRepository products, InventoryEventPublisher events, ProcessedEvents processedEvents) {
        this.products = products;
        this.events = events;
        this.processedEvents = processedEvents;
    }

    /** Saga bước 1: có đơn mới → thử giữ hàng → báo kết quả (Reserved / Rejected). */
    @Transactional
    public void reserve(UUID eventId, OrderCreated order) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Duplicate OrderCreated eventId={} orderId={} — skip (stock NOT reserved again)", eventId, order.orderId());
            return;
        }
        Optional<Product> found = products.findById(order.productId());
        if (found.isEmpty()) {
            log.info("Reject orderId={}: product {} not found", order.orderId(), order.productId());
            events.publish(new InventoryRejected(order.orderId(), order.productId(), InventoryRejected.PRODUCT_NOT_FOUND));
            return;
        }

        Product product = found.get();
        if (product.reserve(order.quantity())) {
            log.info("Reserved orderId={} productId={} quantity={} remaining={}",
                    order.orderId(), product.getId(), order.quantity(), product.getAvailableQuantity());
            events.publish(new InventoryReserved(order.orderId(), product.getId(), order.quantity()));
        } else {
            log.info("Reject orderId={}: out of stock productId={} requested={} available={}",
                    order.orderId(), product.getId(), order.quantity(), product.getAvailableQuantity());
            events.publish(new InventoryRejected(order.orderId(), product.getId(), InventoryRejected.OUT_OF_STOCK));
        }
        // Không cần gọi save(): product là entity "managed" → Hibernate tự UPDATE khi commit (dirty checking).
    }

    @Transactional(readOnly = true)
    public List<Product> findAll() {
        return products.findAll();
    }

    @Transactional(readOnly = true)
    public Product get(UUID productId) {
        return products.findById(productId).orElseThrow(() -> new ProductNotFoundException(productId));
    }
}
