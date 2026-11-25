# 05 — Coding Conventions

## 1. Tech stack & version

| Thành phần | Version | Ghi chú |
|---|---|---|
| Java | 21 (LTS) | Dùng `record`, `sealed`, pattern matching `switch`, virtual threads (tùy chọn) |
| Spring Boot | **4.2.0** (khai báo 1 lần ở parent `pom.xml`) | Mọi module kế thừa — không module nào tự đặt version Boot |
| Spring Cloud | **2026.0.0** (tương thích Boot 4.2.x) | Chỉ dùng cho api-gateway (Phase 4) |
| Spring for Apache Kafka | theo Boot BOM | Không tự set version |
| Kafka broker | `apache/kafka:4.3.2` (KRaft) | |
| Kafka UI | `kafbat/kafka-ui:v1.5.1` | |
| PostgreSQL | `postgres:17-alpine` | Bản 18+ đổi đường dẫn volume — nâng cấp cần đổi compose |
| Build | Maven 3.10.1 qua Maven Wrapper | `./mvnw` (Git Bash) / `mvnw.cmd` (PowerShell) |
| Test | JUnit 5, AssertJ, Testcontainers, Awaitility | |

> ⚠️ **Spring Boot 4 dùng Jackson 3** (package `tools.jackson.*`, annotation vẫn là `com.fasterxml.jackson.annotation`).
> Spring Kafka 4 đổi tên serializer JSON: `JacksonJsonSerializer` / `JacksonJsonDeserializer` (class `JsonSerializer` cũ deprecated).
> Trên Boot 3.5.x: dùng `org.springframework.kafka.support.serializer.JsonSerializer/JsonDeserializer`.
> → **Luôn kiểm tra tài liệu đúng version** trước khi copy code trên mạng.

## 2. Cấu trúc package (mỗi service)

```
com.minishop.order
├── OrderServiceApplication.java
├── api/                      # HTTP layer
│   ├── OrderController.java
│   ├── dto/                  # CreateOrderRequest, OrderResponse (record)
│   └── GlobalExceptionHandler.java
├── application/              # use case, @Transactional ở đây
│   └── OrderService.java
├── domain/                   # entity + business rule, KHÔNG phụ thuộc Spring Web/Kafka
│   ├── Order.java
│   ├── OrderStatus.java
│   └── OrderRepository.java
├── messaging/                # Kafka in/out
│   ├── InventoryEventsListener.java
│   ├── outbox/               # OutboxEvent, OutboxWriter, OutboxPublisher
│   └── KafkaConfig.java      # topic, error handler
└── config/
```

**Quy tắc phụ thuộc:** `api → application → domain ← messaging`. Domain không import gì từ `api` hay `messaging`.

## 3. Đặt tên

| Loại | Quy ước | Ví dụ |
|---|---|---|
| Base package | `com.minishop.<service>` | `com.minishop.inventory` |
| Service / artifactId | kebab-case, hậu tố `-service` | `order-service` |
| Topic | `<aggregate>.events` | `order.events` |
| Event | `<Aggregate><PastTenseVerb>` | `OrderCreated`, `InventoryRejected` |
| Consumer group | = tên service | `inventory-service` |
| Listener class | `<Topic>Listener` | `OrderEventsListener` |
| REST path | `/api/<plural-noun>` | `/api/orders/{id}` |
| Bảng DB | snake_case, số nhiều | `orders`, `outbox_events` |
| Migration | `V<n>__<mô_tả>.sql` | `V2__create_outbox.sql` |

Hằng số tên topic đặt trong `common-events`: `Topics.ORDER_EVENTS`. **Không hard-code chuỗi topic** rải rác.

## 4. REST API

- Request/response DTO là `record`, validate bằng `jakarta.validation` (`@NotNull`, `@Positive`).
- **Không trả entity JPA** ra ngoài.
- Lỗi trả `ProblemDetail` (`application/problem+json`).
- Tạo tài nguyên xử lý bất đồng bộ → `202 Accepted` + header `Location`.
- ID là `UUID`, sinh ở application (không dùng auto-increment — dễ dùng làm Kafka key, không lộ số lượng).

## 5. Kafka

- Producer: **luôn set key** (= aggregateId). **Luôn** đi qua outbox (từ Phase 3).
- Consumer: `@KafkaListener` mỏng — chỉ map event → gọi application service.
- Consumer bỏ qua event type không quan tâm (log DEBUG), **không** ném exception.
- Value = **chuỗi JSON**: `StringSerializer`/`StringDeserializer` + `EventJson` của `common-events` (ADR-0005). Không dùng JSON serializer/type header của Spring Kafka; tên loại event là tên logic qua `@JsonTypeInfo`.
- Listener nhận `ConsumerRecord<String, String>`, gọi `EventJson.readXxxEvent(...)`, rồi `switch` trên sealed interface với `case null ->` cho loại event lạ.
- Business code gọi **port** (`OrderEventPublisher`), không gọi `KafkaTemplate` trực tiếp.
- Mọi topic khai báo bằng bean `NewTopic` (hoặc script) — tắt `auto.create.topics.enable` trên broker.
- Ném exception nghiệp vụ "vĩnh viễn" → đăng ký vào `addNotRetryableExceptions`.

## 6. Persistence

- Schema do **Flyway** quản lý; `spring.jpa.hibernate.ddl-auto=validate` (không bao giờ `update`/`create` ngoài test nháp).
- `@Transactional` đặt ở application service, không đặt ở controller hay listener.
- Entity có `@Version` nếu có thể bị cập nhật đồng thời.

## 7. Cấu hình

- `application.yml` chứa giá trị mặc định cho chạy local (host).
- Profile `docker` (`application-docker.yml`) override host: `kafka:19092`, `postgres:5432`.
- Secret (password) qua env var: `${DB_PASSWORD:postgres}`.

## 8. Logging

- Dùng SLF4J: `private static final Logger log = LoggerFactory.getLogger(X.class);` (dự án **không dùng Lombok** — code tường minh, dễ đọc khi học; snippet `@Slf4j`/`@RequiredArgsConstructor` trong docs/03 chỉ để ngắn gọn). Log có `orderId`/`eventId` để truy vết: `log.info("Reserved stock orderId={} productId={}", ...)`.
- INFO cho sự kiện nghiệp vụ, DEBUG cho event bị bỏ qua, WARN cho chuyển trạng thái không hợp lệ/duplicate, ERROR chỉ khi cần người can thiệp.

## 9. Testing

| Loại | Công cụ | Khi nào |
|---|---|---|
| Unit | JUnit + AssertJ | Domain logic (state machine `Order`, tính stock) |
| Web slice | `@WebMvcTest` | Controller, validation, ProblemDetail |
| Integration | `@SpringBootTest` + Testcontainers (`@ServiceConnection` Kafka & Postgres) | Listener, outbox, idempotency |
| E2E local | `requests.http` / curl qua gateway | Smoke test thủ công |

Test async dùng **Awaitility**, không dùng `Thread.sleep`:
```java
await().atMost(Duration.ofSeconds(10))
       .untilAsserted(() -> assertThat(orderRepo.findById(id)).get()
                              .extracting(Order::getStatus).isEqualTo(CONFIRMED));
```

## 10. Git

- Branch: `feature/<phase>-<mô-tả>` ví dụ `feature/p3-outbox`.
- Commit theo Conventional Commits: `feat(order): add transactional outbox`, `fix(inventory): ...`, `docs: ...`.
- Thay đổi event contract → cập nhật `docs/04-event-catalog.md` trong cùng commit.
