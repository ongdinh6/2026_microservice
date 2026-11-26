# 07 — KEY NOTES ⭐ (đọc lại file này mỗi khi bắt đầu phase mới)

Tổng hợp những điều **phải nắm chắc**. Mỗi ý là một lỗi mà các dự án thật đã trả giá.

## 🔴 Top 10 nguyên tắc không được vi phạm

1. **Kafka là at-least-once → mọi consumer phải idempotent.** Không có ngoại lệ.
2. **Không dual-write.** Không `save()` DB rồi `kafkaTemplate.send()` trong cùng method. Dùng **Outbox**.
3. **Luôn set message key = aggregateId** (orderId). Không key = không có thứ tự.
4. **Thứ tự chỉ đảm bảo trong 1 partition**, không phải toàn topic.
5. **Database per service.** Không JOIN, không đọc DB của service khác.
6. **Event là quá khứ, là sự thật, bất biến.** `OrderCreated`, không phải `CreateOrder`. Đã publish thì không sửa.
7. **Chỉ thêm field, không xóa/đổi tên field** trong event. Cần đổi → event mới hoặc version mới.
8. **Luôn có DLT + phân loại lỗi tạm thời/vĩnh viễn.** Một message hỏng không được làm chết cả consumer (dự án dùng StringDeserializer + `EventDecodingException` not-retryable; nếu dùng JSON deserializer của Spring thì cần `ErrorHandlingDeserializer`).
9. **API trả 202 + PENDING** cho luồng bất đồng bộ. Không giả vờ đồng bộ.
10. **Deploy consumer trước producer** khi thêm event type mới.

## 🟡 Bảng "Vấn đề → Kỹ thuật"

| Vấn đề | Kỹ thuật | Ở đâu |
|---|---|---|
| Transaction qua nhiều service | Saga choreography + compensating event | [03 §1](03-patterns.md#1-saga--choreography) |
| Lưu DB OK, gửi Kafka lỗi | Transactional Outbox + polling publisher | [03 §2](03-patterns.md#2-transactional-outbox) |
| Message trùng | Idempotent consumer (`processed_events`) | [03 §3](03-patterns.md#3-idempotent-consumer) |
| Lỗi tạm thời | Retry với exponential backoff | [03 §4](03-patterns.md#4-retry--dead-letter-topic-dlt) |
| Message độc (poison pill) | Lỗi not-retryable + DLT | [03 §4](03-patterns.md#4-retry--dead-letter-topic-dlt) |
| Event đến sai thứ tự / trễ | Key theo aggregate + state machine bỏ qua chuyển không hợp lệ | [03 §1](03-patterns.md#1-saga--choreography) |
| Oversell khi concurrent | `@Version` optimistic locking + retry | [03 §8](03-patterns.md#8-optimistic-locking) |
| Nhiều instance outbox gửi trùng | `SELECT ... FOR UPDATE SKIP LOCKED` | [03 §2](03-patterns.md#2-transactional-outbox) |
| Truy vết request xuyên service | Correlation ID trong HTTP header + Kafka header + MDC | Phase 5 |
| Thay đổi event an toàn | Envelope có `version`, chỉ additive change | [03 §5](03-patterns.md#5-event-envelope) |

## 🟢 Mental model cần có

- **Synchronous (REST)** = gọi điện: cả hai phải online cùng lúc. **Asynchronous (Kafka)** = gửi thư: người nhận đọc khi rảnh.
- **Kafka không phải queue thông thường** — nó là **log**. Đọc không xóa. Nhiều group đọc độc lập. Có thể replay.
- **Eventual consistency** là đặc tính, không phải bug. Thiết kế UI/API chấp nhận trạng thái trung gian (PENDING).
- **Mọi thứ đều có thể fail ở bất kỳ dòng nào.** Khi review code hãy hỏi: *"nếu crash ngay sau dòng này thì sao?"*

## ⚠️ Lỗi hay gặp khi mới làm

| Lỗi | Hậu quả | Cách tránh |
|---|---|---|
| `kafkaTemplate.send()` không chờ kết quả | Lỗi gửi bị nuốt im lặng | Trong outbox: `.get(timeout)`; nơi khác: `.whenComplete(...)` log lỗi |
| `@Transactional` trên listener nhưng gọi method nội bộ cùng class | Transaction không áp dụng (proxy) | Gọi sang bean khác (application service) |
| `ddl-auto=update` | Schema lệch giữa môi trường | Flyway + `validate` |
| Đặt type header là Java class name | Đổi package → consumer vỡ | `add.type.headers=false` + `@JsonTypeInfo` tên logic |
| Concurrency listener > số partition | Thread thừa không làm gì | `concurrency ≤ partitions` |
| Nhầm `localhost:9092` và `kafka:19092` | Không kết nối được | Host → localhost:9092; container → kafka:19092 |
| Dùng `Thread.sleep` trong test async | Test chập chờn (flaky) | Awaitility |
| Share entity/DTO nghiệp vụ qua module chung | Distributed monolith | `common-events` chỉ chứa **event contract** |
| Listener ném exception cho event không quan tâm | Event vào DLT vô lý | `default ->` log DEBUG và return |

### Bẫy đã gặp thật trong dự án
| Bẫy | Phase | Bài học |
|---|---|---|
| Type erasure làm JSON mất `"type"` | 2 | Ghi generic bằng `writerFor(TypeReference)`; test contract bắt được |
| Port 5432 bị Postgres Windows chiếm | 1 | Lỗi kết nối → kiểm tra *ai đang giữ port* |
| `KafkaTemplate.send()` treo 60s khi Kafka chết | 3 | Đặt `max.block.ms`; "async" không có nghĩa là không bao giờ block |
| Event ma do dual-write | 2→3 | Outbox: ghi 1 nơi (DB), chuyển sang Kafka sau |
| Message trùng trừ kho 2 lần | 2→3 | `processed_events` trong cùng transaction |
| Outbox làm đứt distributed trace | 5 | correlationId nằm trong event (ADR-0006) |
| `@Scheduled` 500ms làm Zipkin ngập trace rỗng | 5 | `ObservationPredicate` bỏ qua scheduled task |
| Group mới đọc lại 7 ngày lịch sử, gửi thông báo cho đơn cũ | 4 | `auto-offset-reset` chỉ áp dụng khi chưa có offset — chọn theo nghiệp vụ |

## 📌 Câu hỏi tự kiểm tra (trả lời được = hiểu dự án)

1. Tại sao order-service trả `202` chứ không phải `201` kèm `CONFIRMED`?
2. Nếu inventory-service tắt 1 giờ, các đơn đặt trong lúc đó ra sao?
3. Outbox giải quyết vấn đề gì? Nó có đảm bảo exactly-once không? Vì sao?
4. Vì sao key của `inventory.events` là `orderId` chứ không phải `productId`?
5. 3 partitions, 4 instance inventory-service cùng group → chuyện gì xảy ra?
6. Một message JSON hỏng xuất hiện trong `order.events` — hệ thống phản ứng thế nào?
7. Thêm field `discount` vào `OrderCreated` — có cần deploy lại inventory-service không?
8. Hai đơn khác nhau mua cùng sản phẩm cuối cùng, cùng lúc — điều gì ngăn oversell?
