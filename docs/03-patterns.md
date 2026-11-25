# 03 — Patterns & kỹ thuật sử dụng

Mỗi pattern: **Vấn đề → Giải pháp → Code mẫu → Lưu ý**. Đây là file quan trọng nhất để hiểu dự án.

| # | Pattern | Giải quyết vấn đề | Phase |
|---|---|---|---|
| 1 | Saga (Choreography) | Transaction trải trên nhiều service | 2 |
| 2 | Transactional Outbox | Dual-write: lưu DB OK nhưng gửi Kafka lỗi (hoặc ngược lại) | 3 |
| 3 | Idempotent Consumer | Message bị gửi trùng (at-least-once) | 3 |
| 4 | Retry + Dead Letter Topic | Lỗi tạm thời & message "độc" | 3 |
| 5 | Event Envelope | Metadata chung, tracing, versioning | 2 |
| 6 | Database per Service | Coupling qua DB | 1 |
| 7 | API Gateway | Một điểm vào duy nhất cho client | 4 |
| 8 | Optimistic Locking | Oversell khi nhiều consumer giảm stock cùng lúc | 3 |

---

## 1. Saga — Choreography

**Vấn đề:** Đặt hàng cần cập nhật 2 DB (orderdb, inventorydb). Không thể dùng 1 transaction ACID xuyên service (2PC chậm, phức tạp, Kafka không hỗ trợ XA).

**Giải pháp:** Chia thành chuỗi **local transaction**, mỗi bước publish event kích hoạt bước tiếp theo. Nếu một bước thất bại → publish event thất bại → các service trước thực hiện **compensating action** (hành động bù).

```
order-service          inventory-service         order-service
[Order PENDING] ──OrderCreated──▶ [reserve stock] ──InventoryReserved──▶ [Order CONFIRMED]
                                        │
                                        └──InventoryRejected──▶ [Order CANCELLED]   ← compensation
```

**Choreography vs Orchestration:**

| | Choreography (dùng) | Orchestration |
|---|---|---|
| Điều phối | Mỗi service tự nghe & phản ứng | 1 orchestrator ra lệnh từng bước |
| Ưu | Đơn giản, ít coupling, không có "não trung tâm" | Dễ nhìn toàn luồng, dễ thêm bước |
| Nhược | Khó theo dõi khi > 4–5 bước | Thêm 1 service, orchestrator thành điểm phức tạp |

→ Xem [ADR-0001](adr/0001-saga-choreography.md).

**State machine của Order** — chỉ cho phép chuyển trạng thái hợp lệ:
```
PENDING ──InventoryReserved──▶ CONFIRMED
PENDING ──InventoryRejected──▶ CANCELLED
(mọi chuyển khác → bỏ qua + log WARN, KHÔNG ném exception)
```

```java
/** @return true nếu đã chuyển trạng thái, false nếu bỏ qua (event trễ/trùng) */
public boolean confirm() {
    if (status != OrderStatus.PENDING) {
        return false;   // listener/application log WARN rồi bỏ qua — KHÔNG ném exception (tránh vào DLT vô lý)
    }
    this.status = OrderStatus.CONFIRMED;
    return true;
}
```

> 🔑 **Key note:** Logic chuyển trạng thái nằm trong **entity (domain)**, không nằm trong listener. Listener chỉ "dịch" event → gọi method domain.

---

## 2. Transactional Outbox

> 📍 **Hiện thực thật trong dự án (Phase 3):** `order-service/.../messaging/outbox/` và `inventory-service/.../messaging/outbox/` (`OutboxWriter`, `OutboxRelay`, `OutboxRepository`). Khác snippet bên dưới: cột `payload` là **TEXT** (giữ nguyên từng byte JSON sẽ gửi; JSONB sẽ sắp xếp lại key/khoảng trắng), use case gọi port `OrderEventPublisher` thay vì `OutboxWriter` trực tiếp, và producer đặt `max.block.ms=5000`. Kiểm chứng: [Lab 03](labs/03-reliability.md).

**Vấn đề — Dual write:**
```java
@Transactional
public Order create(...) {
    orderRepository.save(order);        // (1) ghi DB
    kafkaTemplate.send("order.events", event);  // (2) gửi Kafka
}
```
- Crash giữa (1) và (2) → đơn trong DB, **không ai biết** → đơn PENDING mãi mãi.
- (2) gửi xong nhưng transaction (1) rollback → inventory reserve hàng cho **đơn không tồn tại**.

**Giải pháp:** Ghi event vào bảng `outbox_events` **trong cùng transaction** với dữ liệu nghiệp vụ. Một tiến trình riêng (relay/publisher) đọc bảng outbox và gửi lên Kafka.

```mermaid
flowchart LR
    A[OrderService.create] -->|1 transaction| DB[(orders + outbox_events)]
    P[OutboxPublisher @Scheduled] -->|poll status=NEW| DB
    P -->|send + wait ack| K[(Kafka)]
    P -->|mark SENT| DB
```

```sql
-- V2__create_outbox.sql
CREATE TABLE outbox_events (
    id             UUID PRIMARY KEY,          -- = eventId
    aggregate_type VARCHAR(50)  NOT NULL,     -- 'Order'
    aggregate_id   VARCHAR(100) NOT NULL,     -- orderId → dùng làm Kafka key
    event_type     VARCHAR(100) NOT NULL,     -- 'OrderCreated'
    topic          VARCHAR(100) NOT NULL,
    payload        JSONB        NOT NULL,
    status         VARCHAR(20)  NOT NULL DEFAULT 'NEW',  -- NEW | SENT | FAILED
    attempts       INT          NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    sent_at        TIMESTAMPTZ
);
CREATE INDEX idx_outbox_status_created ON outbox_events (status, created_at);
```

```java
@Service
@RequiredArgsConstructor
public class OrderService {
    private final OrderRepository orders;
    private final OutboxWriter outbox;

    @Transactional
    public Order create(CreateOrderCommand cmd) {
        Order order = orders.save(Order.create(cmd));
        outbox.write(Topics.ORDER_EVENTS, order.getId().toString(),
                     new OrderCreated(order.getId(), order.getProductId(), order.getQuantity()));
        return order;   // commit: cả order lẫn outbox row, hoặc không gì cả
    }
}
```

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxPublisher {
    private final OutboxRepository repo;
    private final KafkaTemplate<String, String> kafka;

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval:1000}")
    @Transactional
    public void publish() {
        // FOR UPDATE SKIP LOCKED → chạy nhiều instance không gửi trùng
        for (OutboxEvent e : repo.lockNextBatch(100)) {
            try {
                ProducerRecord<String, String> record =
                    new ProducerRecord<>(e.getTopic(), e.getAggregateId(), e.getPayload());
                record.headers().add("eventId", e.getId().toString().getBytes(UTF_8));
                record.headers().add("eventType", e.getEventType().getBytes(UTF_8));
                kafka.send(record).get(5, TimeUnit.SECONDS);   // CHỜ ack, đừng fire-and-forget
                e.markSent();
            } catch (Exception ex) {
                e.markFailedAttempt();
                log.warn("Outbox publish failed id={} attempts={}", e.getId(), e.getAttempts(), ex);
                break;  // dừng batch để giữ thứ tự theo created_at
            }
        }
    }
}
```

```java
// OutboxRepository
@Query(value = """
    SELECT * FROM outbox_events
    WHERE status = 'NEW'
    ORDER BY created_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
    """, nativeQuery = true)
List<OutboxEvent> lockNextBatch(@Param("limit") int limit);
```

> 🔑 **Key notes:**
> - Outbox đảm bảo **at-least-once** (gửi xong, chưa kịp mark SENT mà crash → gửi lại) ⇒ consumer **phải** idempotent.
> - Phải `.get()` chờ ack của Kafka trước khi mark SENT.
> - Dọn bảng outbox định kỳ (xóa SENT cũ hơn 7 ngày).
> - Nhớ `@EnableScheduling`.

---

## 3. Idempotent Consumer

> 📍 **Hiện thực thật trong dự án (Phase 3):** `application/idempotency/ProcessedEvents.markProcessed(eventId)` dùng `INSERT … ON CONFLICT (event_id) DO NOTHING` và trả về `true` nếu là lần đầu — **không** dùng `existsById` + `save` như snippet bên dưới (2 câu lệnh, phụ thuộc vào exception khi trùng). Gọi đầu tiên trong use case, cùng transaction.

**Vấn đề:** Cùng 1 event có thể đến nhiều lần (outbox gửi lại, rebalance, retry). Không chống trùng → giảm stock 2 lần.

**Giải pháp:** Lưu `eventId` đã xử lý vào bảng `processed_events` **trong cùng transaction** với thay đổi nghiệp vụ. Primary key đảm bảo không xử lý 2 lần.

```sql
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    consumer     VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
```

```java
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventsListener {
    private final InventoryService inventoryService;

    @KafkaListener(topics = Topics.ORDER_EVENTS, groupId = "inventory-service")
    public void on(EventEnvelope<OrderEvent> envelope) {
        switch (envelope.payload()) {
            case OrderCreated e -> inventoryService.reserve(envelope.eventId(), e);
            default -> log.debug("Ignore eventType={}", envelope.eventType()); // không quan tâm → bỏ qua
        }
    }
}

@Service
@RequiredArgsConstructor
public class InventoryService {
    private final ProcessedEventRepository processed;
    // ...

    @Transactional
    public void reserve(UUID eventId, OrderCreated e) {
        if (processed.existsById(eventId)) {
            log.info("Duplicate event {} — skip", eventId);
            return;
        }
        // ... business logic: giảm stock, ghi outbox InventoryReserved/Rejected
        processed.save(new ProcessedEvent(eventId, "inventory-service"));
        // Nếu 2 thread cùng lúc lọt qua existsById → INSERT thứ 2 vi phạm PK → rollback → an toàn
    }
}
```

> 🔑 **Key note:** Check + business change + insert `processed_events` phải nằm trong **1 transaction**. Tách ra = vô nghĩa.

---

## 4. Retry + Dead Letter Topic (DLT)

> 📍 **Hiện thực thật trong dự án (Phase 3):** `messaging/KafkaConfig.kafkaErrorHandler` ở mỗi service; DLT resolver tường minh `<topic>.DLT` cùng partition. Vì value dùng `StringDeserializer` (ADR-0005), **không** cần `ErrorHandlingDeserializer`: JSON hỏng gây `EventJson.EventDecodingException` **trong listener**, được đăng ký not-retryable → DLT ngay.

**Vấn đề:**
- Lỗi **tạm thời** (DB timeout, deadlock) → nên retry.
- Lỗi **vĩnh viễn** (JSON hỏng, dữ liệu sai) → retry vô ích, và nếu không xử lý sẽ **chặn cả partition** (poison pill).

**Giải pháp:**

```java
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template);   // gửi tới "<topic>.DLT", cùng partition
        var backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000);
        backOff.setMultiplier(2.0);                                     // 1s, 2s, 4s

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(                              // vào DLT ngay, không retry
            ValidationException.class,
            IllegalOrderStateException.class,
            DeserializationException.class);
        return handler;
    }
}
```

```yaml
spring.kafka.consumer:
  key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
  value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
  properties:
    spring.deserializer.value.delegate.class: <JSON deserializer — xem 05-conventions.md>
```

> 🔑 **Key notes:**
> - **Luôn** bọc deserializer bằng `ErrorHandlingDeserializer`. Không có nó, 1 message JSON hỏng làm consumer lỗi lặp vô hạn.
> - Topic DLT (`order.events.DLT`) phải có **số partition ≥ topic gốc** (recoverer gửi vào cùng partition number).
> - DLT không phải thùng rác: cần có cách xem (Kafka UI) và **replay** lại sau khi sửa lỗi.
> - Retry blocking (như trên) chặn partition trong lúc chờ. Muốn non-blocking → `@RetryableTopic` (tìm hiểu sau Phase 3).

---

## 5. Event Envelope

Mọi message có cùng "vỏ bọc" metadata:

```java
public record EventEnvelope<T>(
    UUID eventId,          // duy nhất — dùng cho idempotency
    String eventType,      // "OrderCreated"
    int version,           // version schema của payload, bắt đầu = 1
    String aggregateId,    // orderId — cũng là Kafka key
    Instant occurredAt,
    String correlationId,  // trace xuyên service
    T payload
) {}
```

Payload dùng **sealed interface + record** (Java 21) để pattern matching an toàn:

```java
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = OrderCreated.class,   name = "OrderCreated"),
    @JsonSubTypes.Type(value = OrderConfirmed.class, name = "OrderConfirmed"),
    @JsonSubTypes.Type(value = OrderCancelled.class, name = "OrderCancelled")
})
public sealed interface OrderEvent permits OrderCreated, OrderConfirmed, OrderCancelled {}

public record OrderCreated(UUID orderId, UUID productId, int quantity) implements OrderEvent {}
```

> 🔑 **Key notes — Schema evolution (thay đổi event mà không làm vỡ consumer):**
> - ✅ Được: **thêm** field mới (consumer cũ bỏ qua — bật `FAIL_ON_UNKNOWN_PROPERTIES=false`).
> - ❌ Không được: đổi tên, xóa field, đổi kiểu dữ liệu. → Tạo event mới hoặc tăng `version` và hỗ trợ song song.
> - **Không** dùng Java class name làm type info (header `__TypeId__`) — đổi package là vỡ. Dùng tên logic (`"OrderCreated"`).

---

## 6. Database per Service

- Mỗi service một database (local: chung 1 container Postgres, **khác database**, **khác user**).
- order-service cần tên sản phẩm? → Lưu bản sao (`productName`) vào order lúc tạo, hoặc nghe event `ProductUpdated`. **Không JOIN sang inventorydb.**
- Chấp nhận **eventual consistency**: dữ liệu giữa các service đồng bộ sau vài ms–giây.

## 7. API Gateway

Spring Cloud Gateway — 1 điểm vào cho client:
```yaml
spring.cloud.gateway.server.webflux.routes:   # Spring Cloud 2025.x; bản cũ: spring.cloud.gateway.routes
  - id: order-service
    uri: http://localhost:8081          # trong docker: http://order-service:8081
    predicates: [ Path=/api/orders/** ]
  - id: inventory-service
    uri: http://localhost:8082
    predicates: [ Path=/api/products/** ]
```
Gateway **không** chứa business logic. Chỉ: routing, CORS, auth, rate-limit, correlation-id.

## 8. Optimistic Locking

> 📍 **Hiện thực thật trong dự án (Phase 3):** `Product.version` (Flyway V4 của inventory). Test `InventoryIntegrationTest.concurrentOrdersForSameProductNeverLoseUpdates`.

2 instance inventory-service cùng giảm stock của 1 product (khác orderId → khác partition → chạy song song):
```java
@Entity
public class Product {
    @Id UUID id;
    int availableQuantity;
    @Version long version;   // UPDATE ... WHERE id=? AND version=? → 0 row → OptimisticLockException
}
```
`OptimisticLockException` là lỗi **tạm thời** → để `DefaultErrorHandler` retry (đừng đưa vào not-retryable).
