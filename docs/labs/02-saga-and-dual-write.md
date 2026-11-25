# Lab 02 — Saga qua Kafka & vấn đề Dual-Write (Phase 2)

> ⚠️ Lab này cần **code Phase 2** để thấy lỗi: `git switch master` (hoặc commit Phase 2) trước khi làm. Trên code Phase 3 các thí nghiệm 4 và 5 sẽ cho kết quả **đã được sửa** — xem [Lab 03](03-reliability.md).

> Thời gian: ~45 phút. Thí nghiệm **1 và 4** đã được chạy thật trên máy này (2026-11-24) — số liệu/log trích từ lần chạy đó.
> Thí nghiệm 2, 3, 5 là kết quả **dự đoán** theo lý thuyết — bạn tự chạy và đối chiếu.
> Mục tiêu: **thấy tận mắt** saga chạy, Kafka giữ message khi service chết, consumer group chia tải —
> và **tự tay gây ra "event ma"** để hiểu vì sao Phase 3 cần Outbox.

## Chuẩn bị

1. Hạ tầng: mở 1 cửa sổ **Ubuntu** (giữ WSL sống), kiểm tra `docker compose ps` → kafka, postgres, kafka-ui đều Up.
2. Build (Git Bash, ở thư mục gốc dự án):
   ```bash
   export JAVA_HOME="/c/Program Files/Eclipse Adoptium/jdk-21.0.9.10-hotspot"   # bỏ dòng này nếu đã sửa JAVA_HOME
   ./mvnw install -DskipTests
   ```
3. Mở **2 terminal Git Bash** và chạy mỗi service 1 terminal (xem log trực tiếp):
   ```bash
   # Terminal "INV"
   java -jar inventory-service/target/inventory-service-0.0.1-SNAPSHOT.jar
   # Terminal "ORD"
   java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar
   ```
   (hoặc Run `InventoryServiceApplication` / `OrderServiceApplication` trong IntelliJ)
4. Mở Kafka UI http://localhost:8090 và [order-service/requests.http](../../order-service/requests.http).

Sản phẩm mẫu (ID cố định):

| productId | Tên | Tồn kho ban đầu |
|---|---|---|
| `aaaaaaaa-0000-0000-0000-000000000001` | Mechanical Keyboard | 10 |
| `aaaaaaaa-0000-0000-0000-000000000002` | Wireless Mouse | 3 |
| `aaaaaaaa-0000-0000-0000-000000000003` | 4K Monitor | 0 |

---

## Thí nghiệm 1 — Saga chạy hết vòng (happy path + failure path)

Gửi 4 đơn (requests.http hoặc curl):

| Đơn | productId | quantity | ✅ Kỳ vọng sau ~1 giây |
|---|---|---|---|
| A | ...0001 Keyboard | 2 | `CONFIRMED`, Keyboard còn 8 |
| B | ...0002 Mouse | 4 | `CANCELLED`, `cancelReason=OUT_OF_STOCK`, Mouse vẫn 3 |
| C | ...0003 Monitor | 1 | `CANCELLED`, `OUT_OF_STOCK` |
| D | `bbbbbbbb-0000-0000-0000-000000000009` | 1 | `CANCELLED`, `PRODUCT_NOT_FOUND` |

Ngay sau POST, response là **`202` + `PENDING`** — đúng, vì lúc đó kho chưa xử lý xong. GET lại sau 1 giây mới thấy trạng thái cuối.

**Quan sát log** (đã thấy khi chạy thử):
```
ORD  Published OrderCreated key=a8d5... → order.events-2@0
INV  Received OrderCreated key=a8d5... partition=2 offset=0
INV  Reserved orderId=a8d5... quantity=2 remaining=8
INV  Published InventoryReserved key=a8d5... → inventory.events-2@0
ORD  Received InventoryReserved key=a8d5... partition=2
ORD  Order confirmed orderId=a8d5...
ORD  Published OrderConfirmed key=a8d5... → order.events-2@3
```
🔑 Đơn `a8d5...` nằm ở **partition 2 của CẢ HAI topic**: cùng key + cùng số partition → cùng số partition. Mọi event của 1 đơn luôn đi "cùng làn".

**Kafka UI:** Topics → `order.events` → Messages: thấy `OrderCreated`, `OrderConfirmed`, `OrderCancelled` (cột Key = orderId, Headers có `eventType`).
Consumers → `inventory-service`, `order-service`: lag = 0.

❓ *Tự hỏi:* inventory-service cũng **nhận** `OrderConfirmed`/`OrderCancelled` (log `Received OrderCancelled`) — tại sao? Nó làm gì với chúng? (Gợi ý: `OrderEventsListener`, nhánh `case OrderCancelled`.)

---

## Thí nghiệm 2 — Service chết, Kafka giữ hộ

1. **Tắt inventory-service** (Ctrl+C ở terminal INV).
2. Tạo 3 đơn Keyboard quantity=1. GET → cả 3 **PENDING** (không ai xử lý).
3. Kafka UI → Consumers → `inventory-service`: **lag = 3** (3 message chờ).
4. **Bật lại** inventory-service. Trong vài giây: log `Received OrderCreated` ×3, cả 3 đơn → **CONFIRMED**, lag về 0.

🔑 Với REST, order-service sẽ lỗi ngay khi inventory chết. Với Kafka: order-service **không hề biết** inventory chết — message chờ trong topic, offset của group `inventory-service` giữ "bookmark".

---

## Thí nghiệm 3 — Scale out: 2 instance inventory-service

Terminal thứ 3:
```bash
java -jar inventory-service/target/inventory-service-0.0.1-SNAPSHOT.jar --server.port=8092 --spring.kafka.listener.concurrency=1
```
(Port khác để không đụng 8082; `concurrency=1` để dễ đếm.)

Quan sát log của **cả 2** instance khi instance 2 khởi động: dòng `partitions assigned: [...]` thay đổi → **rebalance** (Lab 01!).
Kafka UI → Consumers → `inventory-service` → thấy 4 member (3 thread của instance 1 + 1 thread instance 2), một thread có 0 partition.

Tạo vài đơn → mỗi `OrderCreated` chỉ được xử lý ở **đúng 1** instance.

⚠️ 2 instance cùng giảm stock của **cùng 1 sản phẩm** cho **2 đơn khác nhau** có thể ghi đè nhau (lost update) → Phase 3 thêm `@Version`. Tắt instance 2 khi xong.

---

## Thí nghiệm 4 — "Event ma": dual-write thất bại ⭐ (quan trọng nhất)

Đọc trước [OrderService.create()](../../order-service/src/main/java/com/minishop/order/application/OrderService.java):
```java
@Transactional
public Order create(...) {
    orders.save(order);                 // (1) ghi DB — CHƯA commit
    events.publish(new OrderCreated()); // (2) gửi Kafka — KHÔNG thuộc transaction DB
    if (chaos) throw ...;               // (3) lỗi → DB ROLLBACK (1). Nhưng (2) đã đi rồi!
}
```

1. Tắt order-service, chạy lại với cờ chaos:
   ```bash
   java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar --app.chaos.fail-after-publish=true
   ```
2. Xem tồn kho Keyboard: `GET http://localhost:8082/api/products/aaaaaaaa-0000-0000-0000-000000000001` (giả sử = 8).
3. Đặt Keyboard **quantity=5**.

✅ Kỳ vọng (đã chạy thử):
| Ở đâu | Thấy gì |
|---|---|
| Response | **HTTP 500** — client nghĩ đặt hàng thất bại |
| orderdb | **Không có** đơn nào quantity=5 (đã rollback) |
| Kafka UI `order.events` | **Có** `OrderCreated` cho orderId đó |
| inventory-service | `Reserved ... quantity=5 remaining=3` — **kho bị trừ 5** |
| order-service log | `WARN Ignore inventory event for unknown orderId=...` |

💥 **Kết quả:** 5 bàn phím bị "giữ" cho một đơn **không tồn tại**. Không ai bán được 5 cái này nữa. Đây là **dual-write problem**.

Chiều ngược lại cũng xảy ra được: DB commit xong nhưng process chết trước khi Kafka thực sự gửi (`send()` là bất đồng bộ, message còn trong buffer) → đơn **PENDING mãi mãi**.

**Dọn dẹp:** tắt order-service, chạy lại **không** có cờ chaos. Muốn trả kho về ban đầu: `docker compose down -v` rồi `up -d` (xóa sạch data) hoặc chấp nhận số liệu lệch — dù sao đó là bài học.

---

## Thí nghiệm 5 (tùy chọn) — Message trùng → trừ kho 2 lần

Kafka UI → Topics → `order.events` → Messages → mở một `OrderCreated` cũ → copy **Key** và **Value**.
Bấm **Produce Message** (góc phải) → dán đúng Key + Value → Produce.

✅ Kỳ vọng: inventory-service log `Reserved ...` **lần nữa**, tồn kho giảm thêm — dù là **cùng `eventId`**.
(Đơn trong order-service không đổi vì state machine `confirm()` bỏ qua lần 2 — nhưng kho thì đã sai.)

Test tự động chứng minh điều này: `InventoryIntegrationTest.knownIssuePhase2_duplicateOrderCreatedReservesTwice`.

---

## Tổng kết

| Thí nghiệm | Bài học | Phase sửa |
|---|---|---|
| 1 | Saga choreography: không service nào "điều khiển" service khác; key giữ thứ tự | — |
| 2 | Kafka tách rời thời gian sống của producer & consumer | — |
| 3 | Scale out = thêm instance cùng group; giới hạn = số partition | Phase 3: `@Version` |
| 4 | **Dual-write**: DB và Kafka không chung transaction → event ma / mất event | **Phase 3: Outbox** |
| 5 | At-least-once → message trùng → trừ kho 2 lần | **Phase 3: Idempotent consumer** |

## Câu hỏi tự kiểm tra
1. Ở thí nghiệm 4, nếu đổi thứ tự thành `publish()` **sau** khi transaction commit (ví dụ gọi từ controller) thì "event ma" còn không? Lỗi gì khác có thể xảy ra?
2. Tại sao order-service **không ném exception** khi nhận event cho đơn không tồn tại? Nếu ném thì chuyện gì xảy ra với partition đó?
3. Ở thí nghiệm 5, tại sao order-service "miễn nhiễm" với message trùng còn inventory-service thì không?

<details>
<summary>Đáp án</summary>

1. Hết "event ma", nhưng thành **mất event**: commit xong, process chết (hoặc Kafka lỗi) trước khi gửi → đơn PENDING mãi. Không có thứ tự nào của 2 lệnh ghi độc lập là an toàn → cần ghi **1 chỗ** (DB) rồi chuyển sang Kafka sau: **Outbox**.
2. Retry không làm đơn xuất hiện → retry vô ích; Spring retry ~10 lần, chặn mọi message phía sau **trong cùng partition** suốt thời gian đó. Lỗi "vĩnh viễn" → log và bỏ qua (Phase 3: đẩy vào DLT để còn dấu vết).
3. Order có state machine: `confirm()` chỉ chạy khi PENDING → tự nhiên idempotent. Product thì `reserve()` lần nào cũng trừ được (nếu còn hàng) → cần ghi nhớ "event này xử lý rồi" (`processed_events`).
</details>
