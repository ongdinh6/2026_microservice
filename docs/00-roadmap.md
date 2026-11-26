# 00 — Lộ trình xây dựng (Roadmap)

Làm **tuần tự** từng phase. Mỗi phase kết thúc bằng một thứ **chạy được và test được**.
Đánh dấu `[x]` khi hoàn thành — Claude Code sẽ đọc file này để biết bạn đang ở đâu.

> 🔑 **Key note:** Đừng nhảy phase. Phase 2 cố ý làm "sai" (dual-write) để Phase 3 bạn *thấy* tại sao cần Outbox. Học qua vấn đề thật nhớ lâu hơn học qua lý thuyết.

---

## Phase 0 — Chuẩn bị môi trường ✅ (2026-11-24)
- [x] Docker: compose chạy trên Docker Engine 28 **trong WSL2 Ubuntu** — xem [06-workflows.md](06-workflows.md#0-docker-trên-máy-này-wsl2)
- [x] Java 21 (Temurin 21)
- [x] Parent `pom.xml` multi-module (Spring Boot 4.2.0) + Maven Wrapper (Maven 3.10.1) — `./mvnw validate` OK
- [x] `docker-compose.yml`: Kafka 4.3.2 (KRaft) + Kafka UI v1.5.1 + Postgres 17 (3 database, 3 user riêng)
- [x] `docker compose up -d` → http://localhost:8090 thấy cluster `minishop-local`
- [x] Tạo topic `demo.hello` bằng CLI, gửi/nhận message có key, xem lag của consumer group

**Kết quả thí nghiệm (ghi lại để nhớ):**
- Key `order-A` (3 message) → **cùng vào partition 2**, offset 0,1,2 đúng thứ tự gửi. `order-B`, `order-C` → partition 0. Partition 1 trống.
  ⇒ Cùng key = cùng partition = giữ thứ tự. Phân bố theo hash nên **không đều** khi ít key.
- Consumer đọc partition 0 hết rồi mới tới partition 2 → **không có thứ tự toàn topic**, chỉ có thứ tự trong partition.
- Sau khi đọc: `CURRENT-OFFSET = LOG-END-OFFSET`, `LAG = 0`. Message **vẫn còn** trong topic (Kafka là log, không phải queue).
- Gửi vào topic chưa tồn tại → `UNKNOWN_TOPIC_OR_PARTITION` (vì `auto.create.topics.enable=false`) — đúng ý đồ.

**Mục tiêu học:** broker, topic, partition, offset, consumer group — xem [02-kafka-fundamentals.md](02-kafka-fundamentals.md).

**Tự làm thêm (khuyến khích):**
- [ ] [Lab 01 — Kafka tổng quan & Rebalance](labs/01-kafka-overview-and-rebalance.md): consumer group, rebalance khi thêm/bớt consumer, kill -9 và `session.timeout.ms`, broadcast giữa các group

## Phase 1 — Service đầu tiên: order-service (chưa có Kafka) ✅ (2026-11-24)
- [x] Testcontainers ↔ Docker: dùng **Docker Desktop** (tự phát hiện qua named pipe), compose vẫn chạy trong WSL
- [x] Module `order-service` (Boot 4.2: webmvc, data-jpa, flyway, validation, actuator, postgresql, testcontainers) — không dùng Lombok
- [x] Entity `Order` (id UUID, customerId, productId, quantity, status, cancelReason, createdAt, updatedAt, version) + state machine `confirm()`/`cancel()`
- [x] Flyway migration `V1__create_orders.sql`
- [x] `POST /api/orders` (202 + Location + PENDING), `GET /api/orders/{id}`
- [x] `GlobalExceptionHandler` trả `ProblemDetail` (RFC 9457) — 400 có danh sách field lỗi, 404 có `orderId`
- [x] Test (18): unit `OrderTest`, `@WebMvcTest` `OrderControllerTest`, `@DataJpaTest`+Testcontainers `OrderRepositoryTest`, `@SpringBootTest` `OrderApiIntegrationTest`
- [x] Chạy thật với Postgres của compose + smoke test bằng curl ([order-service/requests.http](../order-service/requests.http))

**Bài học rút ra ở Phase 1 (sự cố thật đã gặp):**
- **Xung đột port:** `localhost:5432` trỏ vào PostgreSQL cài sẵn trên Windows, không phải container → lỗi `password authentication failed`. Đổi container sang **5433**. Khi gặp lỗi kết nối, trước hết hỏi: *"port này thật ra đang do ai giữ?"* (`netstat -ano | findstr :5432`).
- **`JAVA_HOME` trỏ JDK 20** → `release version 21 not supported`. Maven Wrapper dùng `JAVA_HOME`, không dùng `java` trong PATH.
- **Độ chính xác thời gian:** Java có nano giây, Postgres chỉ micro giây → `createdAt` khác nhau giữa POST và GET. Làm tròn tới micro giây trong domain.
- **`MockMvcTester`:** quên `.exchange()` → mỗi `assertThat` gửi lại request (service bị gọi 4 lần).
- **Database per service được ép thật:** user `order_svc` kết nối `inventorydb` → `permission denied`.

**Mục tiêu học:** cấu trúc package, layering, migration, validation.

## Phase 2 — Kafka producer & consumer cơ bản ✅ code (2026-11-24)
- [x] Module `common-events`: `EventEnvelope`, `Topics`, sealed `OrderEvent` (Created/Confirmed/Cancelled), `InventoryEvent` (Reserved/Rejected), `EventJson` — [ADR-0005](adr/0005-kafka-string-values-with-eventjson.md)
- [x] order-service: publish `OrderCreated` (key = `orderId`) qua port `OrderEventPublisher` → `KafkaOrderEventPublisher`
- [x] Topic khai báo bằng `NewTopic` (3 partitions) — mỗi service khai báo topic nó produce **và** consume
- [x] inventory-service (port 8082): `Product`, seed 3 sản phẩm (Flyway V2), `GET /api/products`, `@KafkaListener` nghe `order.events`
- [x] inventory-service: reserve → `InventoryReserved` / `InventoryRejected(OUT_OF_STOCK | PRODUCT_NOT_FOUND)`
- [x] order-service: nghe `inventory.events` → CONFIRMED/CANCELLED → publish `OrderConfirmed`/`OrderCancelled`
- [x] Test: 5 (common-events) + 22 (order) + 8 (inventory). ⚠️ Integration test cần **Docker Desktop đang mở** — lần chạy cuối Docker Desktop tắt nên 12 test bị SKIP; saga đã được kiểm chứng bằng chạy thật end-to-end
- [ ] Bạn tự quan sát trên Kafka UI: message, key, partition, offset, consumer group lag

**Thí nghiệm bắt buộc** — [Lab 02](labs/02-saga-and-dual-write.md):
- [ ] Tắt inventory-service, tạo đơn, bật lại → đơn vẫn được xử lý (Kafka giữ message)
- [ ] Chạy 2 instance inventory-service cùng group → quan sát rebalance & chia partition
- [ ] "Event ma" bằng `--app.chaos.fail-after-publish=true` → HTTP 500, đơn không có trong DB, nhưng kho bị trừ (**dual-write problem**) — đã chạy thử: Keyboard 8 → 3
- [ ] (Tùy chọn) Gửi lại cùng 1 `OrderCreated` từ Kafka UI → kho bị trừ 2 lần

**Bài học rút ra khi code Phase 2:**
- **Type erasure + Jackson:** ghi `EventEnvelope<?>` → Jackson coi payload là `Object` → JSON mất field `"type"` → consumer nhận `payload = null`. Sửa: `writerFor(TypeReference)`. Test contract ở `common-events` bắt được trước khi lỗi lan sang service.
- **Cùng key + cùng số partition ⇒ cùng số partition ở mọi topic:** đơn ở `order.events-2` thì phản hồi ở `inventory.events-2`.
- **Event cho đơn không tồn tại → log & bỏ qua**, không ném exception (retry không làm đơn xuất hiện, chỉ chặn partition).

## Phase 3 — Độ tin cậy (Reliability) ⭐ phase quan trọng nhất ✅ code (2026-11-25, nhánh `feature/p3-reliability`)
- [x] **Transactional Outbox** trong order-service & inventory-service: `messaging/outbox/` (`OutboxWriter` MANDATORY tx, `OutboxRelay` @Scheduled + `FOR UPDATE SKIP LOCKED`, cleanup SENT > 7 ngày). Port `OrderEventPublisher`/`InventoryEventPublisher` đổi implementation → use case không phải sửa
- [x] **Idempotent Consumer**: `application/idempotency/ProcessedEvents` — `INSERT … ON CONFLICT DO NOTHING` trong transaction của use case
- [x] **Retry + Dead Letter Topic**: `DefaultErrorHandler` (3 retry: 0.5s/1s/2s) + `DeadLetterPublishingRecoverer` → `<topic>.DLT` (3 partitions, retention 14 ngày)
- [x] Poison pill: thay cho `ErrorHandlingDeserializer` (ADR-0005 dùng StringDeserializer) → `EventDecodingException` đăng ký **not-retryable** → DLT ngay
- [x] Optimistic locking `@Version` trên `Product` (Flyway V4)
- [x] Producer `max.block.ms=5000` — khi Kafka chết, relay báo lỗi sau 5s thay vì treo 60s giữ khóa outbox
- [~] Integration test: viết xong (order 7 IT saga, inventory 6 IT gồm duplicate/DLT/concurrency) — ⚠️ **chưa chạy được** vì Docker Desktop tắt (SKIPPED). Bạn chạy `./mvnw verify` khi mở Docker Desktop

**Thí nghiệm bắt buộc** — đã chạy thật trên stack WSL (2026-11-25), chi tiết ở [Lab 03](labs/03-reliability.md):
- [x] Gửi lại cùng 1 `OrderCreated` (cùng eventId) → kho **không đổi** (2 → 2), log `Duplicate … skip`
- [x] Gửi chuỗi không phải JSON → `order.events.DLT` với header `kafka_dlt-exception-cause-fqcn=EventDecodingException`, lag = 0
- [x] Tắt Kafka → POST vẫn `202`, outbox `NEW attempts=3` → bật Kafka → đơn `CONFIRMED` (event **không mất**)
- [x] Chaos "event ma" của Lab 02 trên code mới → HTTP 500, **orders/outbox/kho đều không đổi**

**Bài học rút ra ở Phase 3:**
- **`KafkaTemplate.send()` có thể BLOCK** (chờ metadata, `max.block.ms` mặc định 60s) — không phải lúc nào cũng "bất đồng bộ ngay". Trong relay, điều đó = giữ khóa DB 60s mà không ghi nhận lỗi.
- **Outbox = at-least-once**, không phải exactly-once → idempotent consumer là bắt buộc, không phải tùy chọn.
- **Port/Adapter trả công:** chuyển từ Kafka trực tiếp sang Outbox chỉ đổi 1 class implementation; `OrderService.create()` giữ nguyên lời gọi `events.publish(...)`.
- **Health `DOWN` lúc vừa khởi động** là bình thường (chưa ready) — script kiểm tra phải chờ `UP`, không lấy phản hồi đầu tiên.

## Phase 4 — notification-service + API Gateway ✅ code (2026-11-25, nhánh `feature/p4-notification-gateway`)
- [x] notification-service (8083, notificationdb): nghe `order.events` với group **riêng**, chỉ xử lý `OrderConfirmed` & `OrderCancelled`; idempotent; DLT; `GET /api/notifications[?orderId=]`
- [x] api-gateway (8080, Spring Cloud Gateway 5.1 / Spring Cloud 2026.0.0): route `/api/orders/**`, `/api/products/**`, `/api/notifications/**`; URL tĩnh qua `services.*.url`; `/actuator/gateway/routes`
- [x] Test: `GatewayRoutingTest` 6/6 ✅ (stub bằng JDK HttpServer, không cần Docker); `NotificationIntegrationTest` 5 IT — ⚠️ SKIPPED (Docker Desktop tắt)
- [x] Chạy thật 4 service, gọi mọi thứ qua 8080 — [Lab 04](labs/04-pubsub-and-gateway.md)
- [ ] (Tùy chọn, Phase 6) Mọi request đi qua gateway; service không expose port ra ngoài khi chạy compose

**Bài học rút ra ở Phase 4:**
- **Group mới + `earliest` = đọc lại lịch sử:** notification-service khởi động lần đầu đã gửi 7 thông báo cho đơn cũ (có đơn từ 2 ngày trước). `auto-offset-reset` chỉ áp dụng khi group chưa có offset — chọn giá trị là quyết định nghiệp vụ.
- **Thêm consumer không chạm producer:** order-service không sửa dòng nào.
- **DLT dùng chung giữa nhiều group:** phân biệt bằng header `kafka_dlt-original-consumer-group`.

## Phase 5 — Observability ✅ code (2026-11-26, nhánh `feature/p5-observability`)
- [x] Actuator health + readiness/liveness (từ Phase 1)
- [x] Correlation ID: gateway sinh/kiểm tra `X-Correlation-Id` → HTTP header → MDC → **`EventEnvelope.correlationId`** → outbox (`correlation_id`) → Kafka header → listener bind lại MDC — [ADR-0006](adr/0006-correlation-id-in-envelope.md)
- [x] Micrometer Tracing (Brave) + Zipkin 3.6.1 (`spring-boot-starter-zipkin`, `management.tracing.export.zipkin.endpoint`, sampling 1.0, `spring.kafka.{listener,template}.observation-enabled`)
- [x] Bỏ observation `@Scheduled` (`ObservationPredicate`) — hết trace rỗng của OutboxRelay
- [x] Log: `logging.pattern.correlation` = `[cid=… trace=…]` mọi dòng; JSON ECS bằng `--logging.structured.format.console=ecs`
- [x] Test: gateway 9/9 ✅ (thêm 3 test correlation), `CorrelationIdFilterTest` 3/3 ✅, `EventJsonTest` +1 ✅; IT `correlationIdTravelsThroughOutboxToKafka` — ⚠️ SKIPPED (Docker Desktop tắt)
- [x] Chạy thật: 1 request → `cid=lab05-demo` ở cả 4 service; Zipkin: 1 saga = 4 trace — [Lab 05](labs/05-observability.md)
- [ ] (Chưa làm) `orderId` thành field MDC riêng; MDC cho gateway reactive (`spring.reactor.context-propagation=auto`)

**Bài học rút ra ở Phase 5:**
- **Outbox cắt đứt trace tự động** (thread khác, thời điểm khác) → correlationId phải nằm **trong event**.
- **Observability cũng tạo nhiễu:** `@Scheduled` 500ms → ~4 trace rỗng/giây. Lọc ở nguồn bằng `ObservationPredicate`.
- **Boot 4 đổi tên property:** `management.tracing.export.zipkin.*` (Boot 3: `management.zipkin.tracing.*`). Đọc `spring-configuration-metadata.json` trong jar để chắc chắn.
- **Kiểm tra bằng dữ liệu thật:** thiếu `traceparent` ở order.events chỉ lộ ra khi in header trên topic — script sửa YAML đã sót 1 file vì dòng có comment.
- **MDC không tự đi theo code reactive** (gateway).

## Phase 6 — Đóng gói & mở rộng (tùy chọn)
- [ ] Dockerfile cho mỗi service (multi-stage hoặc `spring-boot:build-image`)
- [ ] Toàn bộ hệ thống chạy bằng 1 lệnh `docker compose --profile app up`
- [ ] Saga timeout: đơn PENDING quá 5 phút → CANCELLED
- [ ] Thêm payment-service (saga 3 bước + compensating action: hoàn kho khi thanh toán lỗi)
- [ ] Chuyển sang Avro + Schema Registry (so sánh với JSON)
- [ ] CI: GitHub Actions chạy `./mvnw verify`
