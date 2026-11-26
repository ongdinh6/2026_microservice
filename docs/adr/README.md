# Architecture Decision Records (ADR)

ADR ghi lại **quyết định kiến trúc + lý do** tại thời điểm quyết định. Khi muốn đổi quyết định, tạo ADR mới với trạng thái `Supersedes ADR-XXXX` — không sửa ADR cũ.

| ADR | Tiêu đề | Trạng thái |
|---|---|---|
| [0001](0001-saga-choreography.md) | Dùng Saga Choreography thay vì Orchestration | Accepted |
| [0002](0002-json-instead-of-avro.md) | Dùng JSON thay vì Avro + Schema Registry | Accepted |
| [0003](0003-outbox-polling-publisher.md) | Outbox với polling publisher thay vì Debezium | Accepted |
| [0004](0004-no-service-discovery.md) | Không dùng service discovery (Eureka) | Accepted |
| [0005](0005-kafka-string-values-with-eventjson.md) | Kafka value là chuỗi JSON qua `EventJson` | Accepted |
| [0006](0006-correlation-id-in-envelope.md) | Correlation ID trong envelope, tracing theo từng chặng | Accepted |

Mẫu:
```markdown
# ADR-XXXX: <Tiêu đề>
- Trạng thái: Proposed | Accepted | Superseded by ADR-YYYY
- Ngày: YYYY-MM-DD
## Bối cảnh
## Quyết định
## Hệ quả (tốt / xấu)
## Phương án đã cân nhắc
```
