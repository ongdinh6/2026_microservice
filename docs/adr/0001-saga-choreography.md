# ADR-0001: Dùng Saga Choreography thay vì Orchestration
- Trạng thái: Accepted
- Ngày: 2026-11-23

## Bối cảnh
Luồng đặt hàng cập nhật dữ liệu ở 2 service (order, inventory), sau này có thể thêm payment. Cần đảm bảo nhất quán mà không dùng distributed transaction (2PC).

## Quyết định
Dùng **Saga Choreography**: mỗi service nghe event và tự phản ứng, publish event kết quả. Không có orchestrator trung tâm.

## Hệ quả
- ✅ Ít thành phần, ít coupling, dễ học bản chất event-driven.
- ✅ Thêm consumer mới (notification) không cần sửa producer.
- ❌ Luồng nghiệp vụ phân tán trong nhiều service → phải có `docs/04-event-catalog.md` + sequence diagram.
- ❌ Khi saga > 4–5 bước sẽ khó theo dõi → xem xét orchestration (ADR mới).

## Phương án đã cân nhắc
- **Orchestration** (order-service làm orchestrator gửi command `ReserveInventory`): rõ ràng hơn nhưng phức tạp hơn mức cần cho 2 bước.
- **2PC/XA**: Kafka không hỗ trợ, khóa tài nguyên lâu, không scale.
