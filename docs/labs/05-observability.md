# Lab 05 — Observability: Correlation ID, Tracing, Structured Logs (Phase 5)

> Thời gian: ~30 phút. Thí nghiệm 1–4 đã chạy thật trên stack WSL (2026-11-26); số liệu bên dưới trích từ lần chạy đó.

## Câu hỏi mà Phase 5 trả lời
Khách gọi tổng đài: *"Tôi đặt hàng lúc 14:52, sao chưa nhận thông báo?"*
Không có observability: mở log của 4 service, dò bằng mắt theo thời gian. Có observability: **1 giá trị** → mọi dòng log + mọi span liên quan.

| Công cụ | Trả lời | Ở đâu trong code |
|---|---|---|
| **Correlation ID** | "Toàn bộ chuyện gì đã xảy ra với yêu cầu này?" — xuyên suốt cả saga | `api-gateway/CorrelationIdGlobalFilter`, `*/observability/Correlation*`, `EventEnvelope.correlationId`, cột `outbox_events.correlation_id` |
| **Distributed tracing** (Micrometer + Brave → Zipkin) | "Mỗi bước mất bao lâu? Bước nào chậm?" | `spring-boot-starter-zipkin`, `management.tracing.*`, `spring.kafka.*.observation-enabled` |
| **Structured logs** (ECS JSON) | "Cho máy tìm/lọc log" (ELK, Loki...) | `--logging.structured.format.console=ecs` |

## Chuẩn bị
`docker compose up -d` (đã thêm **Zipkin** — UI http://localhost:9411), build, chạy 4 service như Lab 04.

---

## Thí nghiệm 1 — Một giá trị, bốn service
```bash
curl -i -X POST http://localhost:8080/api/orders -H "X-Correlation-Id: lab05-demo" \
  -H "Content-Type: application/json" \
  -d '{"customerId":"33333333-3333-3333-3333-333333333333","productId":"aaaaaaaa-0000-0000-0000-000000000001","quantity":1}'
```
✅ Đã thấy: response có `X-Correlation-Id: lab05-demo`; tìm `cid=lab05-demo` trong log:

| Service | Số dòng | Ví dụ |
|---|---|---|
| api-gateway | 1 | `→ POST /api/orders cid=lab05-demo` |
| order-service | 11 | `[cid=lab05-demo trace=6b0846a7…] OrderService : Order created orderId=a74f20df…` |
| inventory-service | 10 | `[cid=lab05-demo trace=6b0846a8…] OrderEventsListener : Received OrderCreated …` |
| notification-service | 1 | `[cid=lab05-demo trace=6b0846aa…] NotificationService : 📧 NOTIFY … [ORDER_CONFIRMED]` |

Kafka header của các event (`kafka-console-consumer --formatter-property print.headers=true`):
```
eventId:6e46…,eventType:OrderCreated,correlationId:lab05-demo,traceparent:00-6b0847…-01
```

🔑 Đường đi của correlationId:
```
gateway (sinh/kiểm tra) → HTTP header → CorrelationIdFilter → MDC
  → OutboxOrderEventPublisher: EventEnvelope.of(..., Correlation.current())  → payload + cột outbox
  → OutboxRelay: bind MDC từ dòng outbox + Kafka header
  → Listener inventory: Correlation.bind(envelope.correlationId())  → MDC → event phát tiếp cũng mang nó
  → ... notification
```
Không gửi header → gateway sinh UUID. Gửi header bậy (`"evil value; DROP TABLE"`, có xuống dòng) → bị thay (test `replacesUnsafeClientCorrelationId`) — header từ client là **dữ liệu không tin cậy**, ghi thẳng vào log = log injection.

---

## Thí nghiệm 2 — Trace bị ĐỨT ở Outbox (và đó là lý do có correlationId)
Mở http://localhost:9411 → Run Query, hoặc API `GET /api/v2/traces?lookback=40000`.

✅ Đã thấy — **1 saga = 4 trace**:
```
① 3 spans  922ms  gateway:SERVER http post → gateway:CLIENT http post → order:SERVER POST /api/orders
② 3 spans  890ms  order:PRODUCER order.events send → notification:CONSUMER process + inventory:CONSUMER process
③ 2 spans  299ms  inventory:PRODUCER inventory.events send → order:CONSUMER inventory.events process
④ 3 spans   28ms  order:PRODUCER order.events send (OrderConfirmed) → notification + inventory CONSUMER
```
- **Trong** mỗi trace: trace nối qua HTTP (gateway → order) và qua Kafka (header `traceparent`, producer → consumer) **tự động**.
- **Giữa** các trace: đứt đúng tại Outbox. Request HTTP kết thúc khi commit; OutboxRelay chạy ở thread `@Scheduled` khác, lúc khác → không còn span cha.
- ② nhánh đôi: 1 event, 2 consumer group (notification + inventory) — nhìn thấy pub/sub trên Zipkin.
- ① và ② lần đầu ~900ms vì KafkaProducer được khởi tạo lười (lazy) ở lần gửi đầu; ④ chỉ 28ms.

🔑 Có thể "nối" trace qua outbox (lưu `traceparent` vào outbox rồi tạo span con khi relay gửi), nhưng phức tạp. Dự án chọn: **trace cho từng chặng, correlationId cho cả hành trình**.

---

## Thí nghiệm 3 — Zipkin ngập trace rỗng (bẫy đã gặp)
Lần chạy đầu: mỗi 500ms OutboxRelay quét bảng → `@Scheduled` cũng được observe → **~4 trace/giây** dạng `task outboxrelay.publishpending` (1 span, không làm gì).

Sửa: `observability/ObservabilityConfig` — `ObservationPredicate` bỏ qua `ScheduledTaskObservationContext`. Kết quả: 40 giây chỉ còn 7 trace, đều có nghĩa (5 của saga + 2 health check).
Bonus: relay send trở thành **gốc** trace → nối sang consumer đẹp như ②③④.

Bẫy thứ 2 cùng lúc: order-service **thiếu header `traceparent`** vì `spring.kafka.template.observation-enabled` bị sót trong YAML → consumer tạo trace mới. Kiểm tra bằng header thật trên topic, không đoán.

---

## Thí nghiệm 4 — Log JSON (ECS)
```bash
java -jar api-gateway/target/api-gateway-0.0.1-SNAPSHOT.jar --logging.structured.format.console=ecs
```
✅ Đã thấy (1 dòng, format lại cho dễ đọc):
```json
{ "@timestamp": "2026-11-26T14:52:48.789Z",
  "log": { "level": "INFO", "logger": "com.minishop.gateway.CorrelationIdGlobalFilter" },
  "process": { "pid": 28044, "thread": { "name": "reactor-http-nio-3" } },
  "service": { "name": "api-gateway", "version": "0.0.1-SNAPSHOT" },
  "message": "→ GET /api/products cid=lab05-json", "ecs": { "version": "8.11" } }
```
Với 3 service servlet (order/inventory/notification), Spring Boot đưa các key MDC (`correlationId`, `traceId`, `spanId`) thành field JSON — **chưa chạy thử trong lab này**, bạn tự kiểm chứng: chạy order-service với cùng cờ rồi tạo 1 đơn.

⚠️ Gateway là **reactive** (WebFlux): MDC gắn với thread, còn request reactive nhảy giữa nhiều thread → log của gateway **không** có `cid`/`trace` trong MDC (thấy `[cid= trace=]`). Vì vậy filter in `cid` ngay trong message. Muốn MDC tự lan: `spring.reactor.context-propagation=auto` (tìm hiểu thêm).

---

## Câu hỏi tự kiểm tra
1. Vì sao không dùng luôn `traceId` làm correlationId cho gọn?
2. Correlation ID lưu ở **cả** envelope JSON **và** Kafka header. Nếu chỉ chọn một, chọn cái nào? Vì sao?
3. Tại sao `Correlation.bind()` phải **khôi phục giá trị cũ** khi đóng, thay vì chỉ `MDC.remove()`?
4. `management.tracing.sampling.probability` mặc định 0.1. Production có nên để 1.0 không?

<details>
<summary>Đáp án</summary>

1. traceId **đổi** sau mỗi lần đi qua Outbox (thí nghiệm 2) → không còn là "1 giá trị cho cả hành trình". Ngoài ra correlationId có thể do **client** đặt (mã đơn bên đối tác, mã ticket hỗ trợ), traceId thì không.
2. **Envelope.** Header là metadata của transport — dễ bị bỏ khi copy/replay message (Kafka UI "Produce", tool chuyển topic), còn envelope đi cùng **nội dung** event và được lưu trong outbox. Header chỉ để tiện lọc/xem.
3. Thread được **tái sử dụng** (pool của Tomcat, consumer thread của Kafka). Bind lồng nhau (ví dụ relay gọi code khác cũng bind) mà `remove()` sẽ xóa luôn giá trị của tầng ngoài. Khôi phục = an toàn với lồng nhau (test `bindRestoresPreviousValue`).
4. Thường **không**: 100% trace tốn băng thông/lưu trữ và chi phí CPU. Hay dùng 1–10% + luôn lấy mẫu request lỗi/chậm (tail-based sampling ở collector). Correlation ID thì luôn có 100% vì chỉ là 1 field trong log.
</details>
