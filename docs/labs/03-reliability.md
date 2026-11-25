# Lab 03 — Reliability: Outbox, Idempotency, DLT (Phase 3)

> Thời gian: ~40 phút. **Cả 5 thí nghiệm đã được chạy thật** trên stack WSL (2026-11-25) — kết quả "✅ Đã thấy" là số liệu thật.
> So sánh trực tiếp với [Lab 02](02-saga-and-dual-write.md): cùng thí nghiệm, code Phase 3.

## Chuẩn bị
Giống Lab 02 (cửa sổ Ubuntu mở, `./mvnw install -DskipTests`, chạy 2 service). Thêm 2 hàm tiện dụng trong **cửa sổ Ubuntu**:
```bash
cd /mnt/d/Git-Workspace/2026_microservice
psqlo() { docker exec postgres psql -U order_svc -d orderdb -c "$1"; }
psqli() { docker exec postgres psql -U inventory_svc -d inventorydb -c "$1"; }
```

## Bảng mới cần biết
| Bảng | Service | Ý nghĩa |
|---|---|---|
| `outbox_events` | order, inventory | Event chờ gửi (`NEW`) / đã gửi (`SENT`), `attempts`, `last_error` |
| `processed_events` | order, inventory | eventId đã xử lý — chặn xử lý trùng |
| `products.version` | inventory | Optimistic locking |

```bash
psqlo "select event_type, status, attempts, created_at from outbox_events order by created_at desc limit 5"
psqli "select * from processed_events order by processed_at desc limit 5"
```

---

## Thí nghiệm 1 — Đường đi của 1 event qua Outbox
Tạo 1 đơn Keyboard. Trong ~1 giây:
```
ORD  (transaction) INSERT orders + INSERT outbox_events(OrderCreated, NEW)   ← cùng commit
ORD  OutboxRelay: Outbox → published OrderCreated key=… → order.events-2@…  ← UPDATE status=SENT
INV  Received OrderCreated eventId=…
INV  (transaction) INSERT processed_events + UPDATE products + INSERT outbox_events(InventoryReserved)
INV  Outbox → published InventoryReserved …
ORD  (transaction) INSERT processed_events + UPDATE orders(CONFIRMED) + INSERT outbox_events(OrderConfirmed)
```
✅ Đã thấy: `OrderCreated SENT attempts=0`, `OrderConfirmed SENT attempts=0` (orderdb), `InventoryReserved SENT` (inventorydb), mỗi DB thêm 1 dòng `processed_events`.

🔑 **Mỗi bước là 1 local transaction** gồm: chống trùng + thay đổi nghiệp vụ + ghi outbox. Không còn bước nào "ghi 2 nơi".

---

## Thí nghiệm 2 — Message trùng KHÔNG còn trừ kho 2 lần
(So sánh: Lab 02 thí nghiệm 5 — kho bị trừ 2 lần.)

Lấy đúng payload `OrderCreated` đã gửi (cùng `eventId`) từ outbox và gửi lại:
```bash
ID=<orderId vừa tạo>
P=$(docker exec postgres psql -U order_svc -d orderdb -tA -c "select payload from outbox_events where aggregate_id='$ID' and event_type='OrderCreated'")
printf '%s|%s\n' "$ID" "$P" | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic order.events --reader-property parse.key=true --reader-property key.separator='|'
```
✅ Đã thấy: Keyboard **2 → 2** (không đổi); log inventory:
`Duplicate OrderCreated eventId=0be898cc-… orderId=f0cd1198-… — skip (stock NOT reserved again)`

(Cách khác: Kafka UI → Produce Message, dán lại Key + Value của một `OrderCreated` cũ.)

---

## Thí nghiệm 3 — Poison pill → DLT, consumer không bị chặn
```bash
printf 'poison-key|this is not json\n' | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic order.events --reader-property parse.key=true --reader-property key.separator='|'

docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order.events.DLT --from-beginning --timeout-ms 6000 \
  --formatter-property print.key=true --formatter-property print.headers=true
```
✅ Đã thấy: record `poison-key  this is not json` trong `order.events.DLT`, header
`kafka_dlt-exception-cause-fqcn:com.minishop.events.EventJson$EventDecodingException`, `kafka_dlt-original-topic:order.events`.
`kafka-consumer-groups --describe --group inventory-service` → lag = 0 ở cả 3 partition.

🔑 JSON hỏng là lỗi **vĩnh viễn** → không retry (đăng ký not-retryable) → vào DLT ngay. Lỗi **tạm thời** (DB timeout, optimistic lock) → retry 0.5s/1s/2s rồi mới DLT.
Kafka UI → Topics → `order.events.DLT` → tab Headers để xem lý do.

---

## Thí nghiệm 4 — Kafka chết, đơn hàng vẫn nhận, event không mất ⭐
```bash
docker compose stop kafka
```
Tạo 1 đơn Mouse quantity=1.

✅ Đã thấy:
| Thời điểm | Kết quả |
|---|---|
| POST khi Kafka chết | **HTTP 202**, `PENDING` — đặt hàng không phụ thuộc Kafka |
| Sau 20s | outbox: `NEW attempts=3 err=KafkaException: Send failed` |
| `docker compose start kafka` | sau vài giây: `OrderCreated SENT attempts=5`, đơn **CONFIRMED** |

So sánh Phase 2: `kafka.send()` lỗi → log ERROR "event is LOST" → đơn PENDING mãi.

💡 Lần chạy đầu tiên (chưa cấu hình `max.block.ms`) thấy `attempts=0` sau 25s: `send()` **treo tới 60s** chờ metadata — relay giữ khóa outbox mà không ghi nhận lỗi. Đã đặt `max.block.ms: 5000`.

---

## Thí nghiệm 5 — "Event ma" của Lab 02 trên code Phase 3
```bash
java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar --app.chaos.fail-after-publish=true
```
Đặt Keyboard quantity=2.

✅ Đã thấy: **HTTP 500**, và: `orders 7 → 7`, `outbox_events 4 → 4`, `Keyboard 2 → 2`.
Lab 02 (Phase 2) cùng thí nghiệm: kho bị trừ 8 → 3 cho đơn không tồn tại.

🔑 `events.publish()` giờ chỉ INSERT vào outbox trong **cùng transaction** → exception → rollback **cả đơn lẫn event**. Không có gì rời khỏi DB.
Tắt service, chạy lại **không** có cờ chaos.

---

## Tổng kết: Phase 2 vs Phase 3

| Tình huống | Phase 2 | Phase 3 |
|---|---|---|
| Lỗi sau khi publish, DB rollback | Event ma, kho bị trừ oan | Không có gì được gửi |
| Kafka chết khi đặt hàng | Event mất, đơn PENDING mãi | Event chờ trong outbox, gửi khi Kafka sống lại |
| Cùng event đến 2 lần | Trừ kho 2 lần | Lần 2 bị bỏ qua |
| Message JSON hỏng | Spring retry ~10 lần rồi bỏ, không dấu vết | Vào `.DLT` ngay, có header lý do |
| 2 thread trừ kho 1 sản phẩm | Lost update | `@Version` → retry → đúng |

## Câu hỏi tự kiểm tra
1. Relay gửi Kafka thành công nhưng crash trước khi UPDATE `status=SENT`. Chuyện gì xảy ra? Hệ thống có sai không?
2. Tại sao `markProcessed()` được gọi **đầu tiên** trong use case mà vẫn đúng khi nghiệp vụ phía sau bị lỗi?
3. Tại sao relay `break` khỏi batch khi 1 event gửi lỗi, thay vì bỏ qua và gửi event tiếp theo?
4. Có nên đăng ký `ObjectOptimisticLockingFailureException` là not-retryable không?

<details>
<summary>Đáp án</summary>

1. Lần quét sau gửi **lại** event đó → consumer nhận 2 lần → `processed_events` chặn lần 2. Hệ thống đúng — đây chính là lý do outbox **bắt buộc** đi kèm idempotent consumer.
2. INSERT `processed_events` nằm trong **cùng transaction**: nghiệp vụ lỗi → rollback xóa luôn dòng đó → lần retry thấy "chưa xử lý" và làm lại từ đầu.
3. Các event sau có thể thuộc **cùng đơn** (vd `OrderConfirmed` sau `OrderCreated`). Gửi event sau trước event trước = đảo thứ tự. Dừng batch giữ nguyên thứ tự `created_at`.
4. Không. Đó là lỗi **tạm thời**: retry sẽ đọc phiên bản mới và thành công. Not-retryable chỉ dành cho lỗi mà retry **chắc chắn** vô ích (JSON hỏng, dữ liệu sai).
</details>
