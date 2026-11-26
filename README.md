# Mini-Shop — Microservices + Kafka (Java 21 / Spring Boot)

Dự án học tập: hệ thống đặt hàng event-driven gồm 3 service giao tiếp qua Apache Kafka.

```
Client → api-gateway → order-service ──order.events──▶ inventory-service
                            ▲                             │
                            └──────inventory.events───────┘
                       order.events ──▶ notification-service
```

## Bắt đầu nhanh
```bash
docker compose up -d                 # Kafka + Kafka UI (:8090) + Postgres
./mvnw clean install -DskipTests
./mvnw -pl order-service spring-boot:run   # lặp lại cho từng service
```

## Tài liệu
| File | Nội dung |
|---|---|
| [docs/00-roadmap.md](docs/00-roadmap.md) | Lộ trình theo phase + checklist |
| [docs/01-architecture.md](docs/01-architecture.md) | Kiến trúc, service, luồng nghiệp vụ |
| [docs/02-kafka-fundamentals.md](docs/02-kafka-fundamentals.md) | Kafka tối thiểu cần biết + CLI |
| [docs/03-patterns.md](docs/03-patterns.md) | Saga, Outbox, Idempotency, DLT, ... |
| [docs/04-event-catalog.md](docs/04-event-catalog.md) | Hợp đồng event / topic |
| [docs/05-conventions.md](docs/05-conventions.md) | Quy ước code |
| [docs/06-workflows.md](docs/06-workflows.md) | Quy trình làm việc, docker compose, debug |
| [docs/07-key-notes.md](docs/07-key-notes.md) | ⭐ Những điều phải nhớ |
| [docs/adr/](docs/adr/) | Quyết định kiến trúc |
| [docs/labs/](docs/labs/) | Bài thực hành (Lab 01: Kafka & Rebalance; Lab 02: Saga & Dual-write; Lab 03: Reliability; Lab 04: Pub/Sub & Gateway; Lab 05: Observability) |
