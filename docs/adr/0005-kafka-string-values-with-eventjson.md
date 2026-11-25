# ADR-0005: Kafka value là chuỗi JSON, mã hóa bằng `EventJson` (không dùng JSON serializer của Spring Kafka)
- Trạng thái: Accepted
- Ngày: 2026-11-24

## Bối cảnh
Event có dạng generic `EventEnvelope<OrderEvent>`, payload đa hình (sealed interface + `@JsonTypeInfo`).
JSON (de)serializer của Spring Kafka dựa vào type header (`__TypeId__` = tên class Java) hoặc 1 "default type" cố định —
cả hai không biểu diễn tốt kiểu generic, và type header làm consumer phụ thuộc tên class/package của producer.
Spring Kafka 4 / Jackson 3 còn đổi tên class serializer so với tài liệu Boot 3 → dễ copy nhầm.

## Quyết định
- Producer/consumer dùng `StringSerializer`/`StringDeserializer`.
- `common-events` cung cấp `EventJson.write(...)`, `readOrderEvent(...)`, `readInventoryEvent(...)` (Jackson 3, cấu hình tolerant reader:
  bỏ qua field lạ, event type lạ → `payload = null`).
- Listener nhận `ConsumerRecord<String, String>` và tự gọi `EventJson`.

## Hệ quả
- ✅ Message trên Kafka UI/CLI là JSON thuần, không header "ma thuật".
- ✅ Không phụ thuộc tên class Java giữa các service.
- ✅ Outbox (Phase 3) lưu đúng chuỗi JSON này và gửi nguyên văn.
- ⚠️ Phải ghi bằng kiểu đầy đủ (`writerFor(TypeReference)`) — do type erasure, ghi `EventEnvelope<?>` sẽ mất field `"type"`. Đã gặp và có test bắt.
- ⚠️ Lỗi giải mã (JSON hỏng) xảy ra **trong listener** (`EventDecodingException`), không ở deserializer → Phase 3 đăng ký nó là
  not-retryable để đẩy thẳng vào DLT (thay cho `ErrorHandlingDeserializer`).

## Phương án đã cân nhắc
- `JacksonJsonSerializer`/`JacksonJsonDeserializer` + type headers: phụ thuộc tên class, khó với generic.
- Mỗi topic một class envelope cụ thể (không generic): lặp code.
- Avro/Protobuf + Schema Registry: xem ADR-0002.
