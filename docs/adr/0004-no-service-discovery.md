# ADR-0004: Không dùng service discovery (Eureka)
- Trạng thái: Accepted
- Ngày: 2026-11-23

## Bối cảnh
Gateway cần biết địa chỉ các service. Các service giao tiếp với nhau qua Kafka, không gọi REST trực tiếp.

## Quyết định
Gateway route bằng **URL tĩnh** cấu hình trong `application.yml` (local: `localhost:<port>`, docker: `<service-name>:<port>` qua DNS của compose).

## Hệ quả
- ✅ Bớt 1 service hạ tầng, khởi động nhanh, ít điểm lỗi.
- ❌ Không tự load-balance nhiều instance cùng service ở tầng HTTP (Kafka consumer group vẫn scale được).

## Khi nào xem lại
Khi chạy nhiều instance HTTP động mà không có Kubernetes (K8s Service đã thay thế vai trò discovery).
