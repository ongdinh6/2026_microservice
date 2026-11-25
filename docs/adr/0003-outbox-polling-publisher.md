# ADR-0003: Outbox với polling publisher thay vì Debezium
- Trạng thái: Accepted
- Ngày: 2026-11-23

## Bối cảnh
Cần tránh dual-write khi vừa ghi DB vừa publish event.

## Quyết định
Dùng **Transactional Outbox** với publisher `@Scheduled` poll bảng `outbox_events` mỗi 1 giây, khóa bằng `FOR UPDATE SKIP LOCKED`.

## Hệ quả
- ✅ Chỉ cần Spring + Postgres, dễ hiểu, dễ test.
- ✅ Hỗ trợ nhiều instance nhờ `SKIP LOCKED`.
- ❌ Độ trễ ~ chu kỳ poll (≤ 1s), tăng tải DB nhẹ.
- ❌ At-least-once → consumer phải idempotent (vốn đã bắt buộc).

## Phương án đã cân nhắc
- **Debezium CDC** (đọc WAL Postgres): latency thấp, không poll, nhưng thêm Kafka Connect + cấu hình phức tạp.
- **Kafka transaction + DB transaction (ChainedTransactionManager)**: không thực sự atomic, deprecated.
- **`@TransactionalEventListener(AFTER_COMMIT)` rồi send**: vẫn mất event nếu crash sau commit.
