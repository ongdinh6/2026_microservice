# ADR-0002: Dùng JSON thay vì Avro + Schema Registry
- Trạng thái: Accepted
- Ngày: 2026-11-23

## Bối cảnh
Cần định dạng serialize event. Dự án nhỏ, một người phát triển, mục tiêu học tập; cần dễ đọc message trên Kafka UI/CLI.

## Quyết định
Dùng **JSON** (Jackson) với `@JsonTypeInfo` tên logic. Contract dùng chung qua module Maven `common-events`. Tài liệu hóa trong `docs/04-event-catalog.md`.

## Hệ quả
- ✅ Đọc trực tiếp được, debug dễ, không cần thêm hạ tầng.
- ❌ Không có kiểm tra tương thích schema tự động → phải tuân thủ quy tắc "chỉ thêm field" bằng kỷ luật + review.
- ❌ Payload lớn hơn Avro/Protobuf.

## Phương án đã cân nhắc
- **Avro + Schema Registry**: kiểm soát evolution tốt, nhưng thêm container, plugin generate code. Sẽ thử ở Phase 6.
- **Protobuf**: tương tự Avro.
