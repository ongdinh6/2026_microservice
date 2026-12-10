# ADR-0006: Correlation ID nằm trong event envelope, tracing chỉ theo từng chặng
- Trạng thái: Accepted
- Ngày: 2026-11-26

## Bối cảnh
Cần truy vết 1 yêu cầu đặt hàng qua gateway → order → Kafka → inventory → Kafka → order → notification.
Micrometer Tracing lan truyền trace tự động qua HTTP và Kafka header, nhưng **Transactional Outbox cắt đứt** chuỗi đó:
event được gửi bởi `OutboxRelay` ở thread `@Scheduled`, sau khi request gốc đã kết thúc → không có span cha.
Đo thực tế (Lab 05): 1 saga = 4 trace riêng biệt.

## Quyết định
- **Correlation ID** (`X-Correlation-Id`) do gateway sinh/kiểm tra, đưa vào MDC, ghi vào **`EventEnvelope.correlationId`**
  (và cột `outbox_events.correlation_id`, Kafka header `correlationId` để tiện xem). Listener bind lại vào MDC → event phát tiếp mang cùng giá trị.
- **Tracing** (Brave → Zipkin) giữ nguyên ở mức từng chặng; không tự nối trace qua outbox.
- Bỏ observation của `@Scheduled` (`ObservationPredicate`) để relay send là gốc trace.

## Hệ quả
- ✅ 1 giá trị tìm được toàn bộ log của cả saga, kể cả khi replay message (giá trị nằm trong nội dung event).
- ✅ Không phụ thuộc vào thư viện tracing; vẫn chạy khi tắt tracing/sampling thấp.
- ❌ Zipkin không vẽ được cả saga thành 1 cây — phải ghép các trace theo correlationId.
- ❌ Mỗi service copy `Correlation`/`CorrelationIdFilter` (giống cách làm với outbox).

## Phương án đã cân nhắc
- **Lưu `traceparent` vào outbox, relay tạo span con / span link**: nối được trace, nhưng phức tạp, dễ sai; xem xét khi cần.
- **Dùng traceId làm correlationId**: không được vì traceId đổi sau outbox.
- **Chỉ dùng Kafka header cho correlationId**: header dễ bị rơi khi replay/copy message; envelope an toàn hơn.
