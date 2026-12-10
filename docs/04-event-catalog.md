# 04 — Event Catalog (hợp đồng giữa các service)

> Đây là **nguồn sự thật** về event. Thêm/sửa event → cập nhật file này **trong cùng commit** với code.
> Dùng skill `/add-kafka-event` để làm đúng quy trình.

## Topics

| Topic | Partitions | Key | Owner (producer duy nhất) | Consumers (group-id) | Retention |
|---|---|---|---|---|---|
| `order.events` | 3 | `orderId` | order-service | inventory-service, notification-service | 7 ngày |
| `inventory.events` | 3 | `orderId` | inventory-service | order-service | 7 ngày |
| `order.events.DLT` | 3 | giữ nguyên | (DeadLetterPublishingRecoverer của **inventory-service và notification-service**) | — (xem bằng Kafka UI) | 14 ngày |
| `inventory.events.DLT` | 3 | giữ nguyên | (DeadLetterPublishingRecoverer) | — | 14 ngày |

**Quy ước tên topic:** `<aggregate>.events` (số nhiều, chữ thường, dấu chấm). DLT = `<topic>.DLT` (mặc định của Spring Kafka).
**Quy tắc:** mỗi topic có **đúng 1 service owner** được phép produce.

> ⚠️ Key của `inventory.events` là **orderId** (không phải productId), vì order-service cần nhận event của cùng 1 đơn theo đúng thứ tự.

## Envelope (áp dụng cho mọi event)

```json
{
  "eventId": "7b1d0c8e-3f5a-4a7e-9a39-2d6a1c9f0e11",
  "eventType": "OrderCreated",
  "version": 1,
  "aggregateId": "a3f9...-orderId",
  "occurredAt": "2026-11-23T10:15:30.123Z",
  "correlationId": "c0ffee-...",
  "payload": { "type": "OrderCreated", "...": "..." }
}
```
Kafka headers: `eventId`, `eventType` (để lọc/debug không cần parse body); từ Phase 5 thêm `correlationId` (bản sao của field trong envelope) và `traceparent` (W3C, do Micrometer Tracing gắn).

`correlationId` trong envelope: được điền từ Phase 5 (trước đó luôn `null`). Nguồn sự thật là **field trong envelope**, không phải header (ADR-0006).

Mã hóa: `StringSerializer` + `EventJson` (Jackson 3) — field lạ bị bỏ qua, `type` lạ → `payload = null` (consumer log DEBUG rồi bỏ qua). Xem [ADR-0005](adr/0005-kafka-string-values-with-eventjson.md).

---

## order.events

### OrderCreated (v1)
Khi đơn hàng mới được tạo, trạng thái PENDING.
```json
{ "type": "OrderCreated", "orderId": "uuid", "customerId": "uuid", "productId": "uuid", "quantity": 2 }
```
Consumers: **inventory-service** (reserve stock).

### OrderConfirmed (v1)
Khi kho đã giữ hàng thành công.
```json
{ "type": "OrderConfirmed", "orderId": "uuid", "customerId": "uuid" }
```
Consumers: **notification-service**.

### OrderCancelled (v1)
Khi đơn bị hủy.
```json
{ "type": "OrderCancelled", "orderId": "uuid", "customerId": "uuid", "reason": "OUT_OF_STOCK" }
```
Consumers: **notification-service**. (Phase 6: inventory-service nghe để hoàn kho nếu đã reserve.)

---

## inventory.events

### InventoryReserved (v1)
```json
{ "type": "InventoryReserved", "orderId": "uuid", "productId": "uuid", "quantity": 2 }
```
Consumers: **order-service** → CONFIRMED.

### InventoryRejected (v1)
```json
{ "type": "InventoryRejected", "orderId": "uuid", "productId": "uuid", "reason": "OUT_OF_STOCK | PRODUCT_NOT_FOUND" }
```
Consumers: **order-service** → CANCELLED.

---

## Changelog
| Ngày | Thay đổi |
|---|---|
| 2026-11-23 | Khởi tạo catalog v1 |
| 2026-11-26 | Phase 5: `correlationId` được điền; thêm header `correlationId`, `traceparent`. Không đổi schema (field đã có từ v1). |
| 2026-11-25 | Phase 4: notification-service (group `notification-service`) consume `order.events`; `order.events.DLT` có 2 bên ghi — phân biệt bằng header `kafka_dlt-original-consumer-group`. Không đổi contract. |
| 2026-11-24 | Phase 2: hiện thực toàn bộ 5 event v1 trong `common-events` (`com.minishop.events.order.*`, `com.minishop.events.inventory.*`). Value = chuỗi JSON qua `EventJson` (ADR-0005). |
