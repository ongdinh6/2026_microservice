# 01 — Kiến trúc tổng quan (Mini-Shop)

## 1. Bài toán

Một cửa hàng online tối giản:

1. Khách hàng **đặt hàng** (order) gồm `productId` + `quantity`.
2. Hệ thống **giữ hàng trong kho** (reserve inventory).
3. Nếu đủ hàng → đơn hàng **CONFIRMED**, không đủ → **CANCELLED**.
4. Khách hàng nhận **thông báo** (notification — giả lập bằng log).

Bài toán đủ nhỏ để code trong vài tuần, nhưng đủ "thật" để gặp các vấn đề cốt lõi của microservice:
distributed transaction, eventual consistency, duplicate message, retry, ordering.

## 2. Sơ đồ

```mermaid
flowchart LR
    Client([Client / Postman]) -->|HTTP| GW[api-gateway :8080]
    GW -->|/api/orders/**| OS[order-service :8081]
    GW -->|/api/products/**| IS[inventory-service :8082]

    OS -- OrderCreated / OrderConfirmed / OrderCancelled --> T1[(topic: order.events)]
    T1 --> IS
    T1 --> NS[notification-service :8083]
    IS -- InventoryReserved / InventoryRejected --> T2[(topic: inventory.events)]
    T2 --> OS

    OS --- DB1[(orderdb)]
    IS --- DB2[(inventorydb)]
    NS --- DB3[(notificationdb)]
```

## 3. Luồng chính (Happy path + Failure path)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant K as Kafka
    participant I as inventory-service
    participant N as notification-service

    C->>O: POST /api/orders
    O->>O: save Order(PENDING) + outbox row (1 DB transaction)
    O-->>C: 202 Accepted {orderId, status: PENDING}
    O->>K: OrderCreated (key=orderId) → order.events
    K->>I: OrderCreated
    alt đủ hàng
        I->>I: giảm stock, lưu reservation
        I->>K: InventoryReserved → inventory.events
        K->>O: InventoryReserved
        O->>O: Order → CONFIRMED
        O->>K: OrderConfirmed
    else thiếu hàng
        I->>K: InventoryRejected(reason)
        K->>O: InventoryRejected
        O->>O: Order → CANCELLED
        O->>K: OrderCancelled
    end
    K->>N: OrderConfirmed / OrderCancelled
    N->>N: gửi thông báo (log)
```

> 🔑 **Key note:** API trả về `202 Accepted` + trạng thái `PENDING`, **không** trả `CONFIRMED` ngay.
> Đây là bản chất của hệ thống bất đồng bộ (asynchronous) — client phải poll `GET /api/orders/{id}`
> hoặc nhận notification. Đừng cố "chờ Kafka trả lời" trong HTTP request.

## 4. Danh sách service

| Service | Port | Trách nhiệm | Sở hữu dữ liệu | Produce | Consume |
|---|---|---|---|---|---|
| `api-gateway` | 8080 | Routing, CORS, (sau này) auth, rate limit | — | — | — |
| `order-service` | 8081 | Tạo & quản lý vòng đời đơn hàng | `orders`, `outbox_events`, `processed_events` | `order.events` | `inventory.events` |
| `inventory-service` | 8082 | Quản lý sản phẩm & tồn kho, reserve hàng | `products`, `reservations`, `processed_events` | `inventory.events` | `order.events` |
| `notification-service` | 8083 | Gửi thông báo cho khách | `notifications`, `processed_events` | — | `order.events` |

Hạ tầng (docker compose):

| Thành phần | Port host | Ghi chú |
|---|---|---|
| Kafka (KRaft, 1 broker) | 9092 | Trong network docker: `kafka:19092` |
| Kafka UI | 8090 | Xem topic, message, consumer group, lag |
| Zipkin | 9411 | Phase 5: xem distributed trace (lưu trong bộ nhớ) |
| PostgreSQL | **5433** (5432 bị Postgres cài trên Windows chiếm) | 1 container, **3 database riêng** (orderdb, inventorydb, notificationdb); trong docker network: `postgres:5432` |

## 5. Nguyên tắc kiến trúc (bắt buộc tuân thủ)

1. **Database per service** — service A **không bao giờ** đọc/ghi DB của service B. Muốn dữ liệu của B → nghe event của B hoặc gọi API của B.
2. **Giao tiếp giữa service = Kafka event** (async). Không gọi REST đồng bộ giữa các service trong luồng nghiệp vụ chính (tránh coupling + cascading failure).
3. **Event là "sự thật đã xảy ra"** — đặt tên ở thì quá khứ: `OrderCreated`, không phải `CreateOrder`.
4. **Mỗi service deploy độc lập** — có `pom.xml`, `Dockerfile`, `application.yml` riêng; chỉ chia sẻ module `common-events` (contract).
5. **Mọi consumer phải idempotent** — Kafka đảm bảo *at-least-once*, message có thể đến 2 lần.

## 6. Cấu trúc thư mục (mục tiêu)

```
2026_microservice/
├── CLAUDE.md
├── README.md
├── pom.xml                      # parent POM (Maven multi-module)
├── mvnw, mvnw.cmd, .mvn/        # Maven Wrapper — không cần cài Maven
├── docker-compose.yml           # Kafka, Kafka UI, Postgres
├── infra/
│   └── postgres/init.sql        # tạo 3 database
├── common-events/               # event contract (record + sealed interface), KHÔNG chứa logic
├── api-gateway/
├── order-service/
├── inventory-service/
├── notification-service/
├── docs/                        # tài liệu (bạn đang đọc)
└── .claude/skills/              # skills cho Claude Code
```

Cấu trúc package trong mỗi service — xem [05-conventions.md](05-conventions.md).

## 7. Những thứ CỐ Ý chưa dùng (và lý do)

| Không dùng | Lý do | Khi nào nên thêm |
|---|---|---|
| Eureka / Consul (service discovery) | Docker compose đã có DNS theo tên service; ít service | Khi chạy nhiều instance động, không có K8s |
| Config Server | `application.yml` + env var là đủ | Khi có nhiều môi trường & nhiều service |
| Schema Registry + Avro | JSON dễ đọc, dễ debug khi học | Khi nhiều team, cần kiểm soát schema evolution chặt — xem [ADR-0002](adr/0002-json-instead-of-avro.md) |
| Debezium (CDC) cho outbox | Polling publisher đơn giản, đủ dùng | Khi throughput cao, cần latency thấp |
| Kubernetes | Docker compose đủ cho local | Khi deploy thật |

> 🔑 **Key note:** Microservice tốt bắt đầu bằng **ít** công cụ nhất có thể. Mỗi công cụ thêm vào phải giải quyết một vấn đề bạn **đang thực sự gặp**.
