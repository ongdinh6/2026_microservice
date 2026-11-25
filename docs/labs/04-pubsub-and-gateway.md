# Lab 04 — Pub/Sub nhiều group & API Gateway (Phase 4)

> Thời gian: ~30 phút. Thí nghiệm 1–3 đã chạy thật trên stack WSL (2026-11-25); thí nghiệm 4 là dự đoán — bạn tự chạy và đối chiếu.

## Chuẩn bị
Chạy 4 service (mỗi cái 1 terminal, thứ tự không bắt buộc nhưng dễ đọc log):
```bash
java -jar inventory-service/target/inventory-service-0.0.1-SNAPSHOT.jar
java -jar order-service/target/order-service-0.0.1-SNAPSHOT.jar
java -jar notification-service/target/notification-service-0.0.1-SNAPSHOT.jar
java -jar api-gateway/target/api-gateway-0.0.1-SNAPSHOT.jar
```
Từ giờ client **chỉ gọi port 8080**.

```
Client ──▶ api-gateway :8080 ─┬─ /api/orders/**        ─▶ order-service :8081
                              ├─ /api/products/**      ─▶ inventory-service :8082
                              └─ /api/notifications/** ─▶ notification-service :8083
```

---

## Thí nghiệm 1 — Gateway định tuyến
```bash
curl http://localhost:8080/actuator/gateway/routes      # bảng route đang chạy
curl http://localhost:8080/api/products                  # → inventory-service
curl -o /dev/null -w '%{http_code}\n' http://localhost:8080/api/unknown   # 404
```
✅ Đã thấy: 3 route `order-service → :8081`, `inventory-service → :8082`, `notification-service → :8083`; path lạ → 404.

🔑 Gateway **không biết** nghiệp vụ. Nó chỉ nhìn path và chuyển tiếp. Toàn bộ cấu hình nằm trong `api-gateway/src/main/resources/application.yml` — không có dòng Java nào về routing.

---

## Thí nghiệm 2 — Một event, hai service phản ứng độc lập
Đặt 2 đơn qua gateway (Keyboard quantity=1 và Monitor quantity=1), đợi 2 giây:
```bash
curl "http://localhost:8080/api/notifications?orderId=<orderId>"
```
✅ Đã thấy:
```
CONFIRMED → "Đơn hàng 57f5… đã được xác nhận. Cảm ơn bạn đã mua sắm!"
CANCELLED → "Rất tiếc, đơn hàng 47ea… đã bị hủy. Lý do: sản phẩm đã hết hàng."
```
So sánh offset 2 group trên cùng topic (Kafka UI → Consumers, hoặc CLI):
```
inventory-service     P0 offset=7  P1 offset=3  P2 offset=11
notification-service  P0 offset=7  P1 offset=3  P2 offset=11
```
🔑 Cùng topic `order.events`, **2 group, 2 bookmark riêng**. Thêm notification-service: order-service **không sửa dòng nào**, không cần biết notification-service tồn tại.

---

## Thí nghiệm 3 — Bẫy "group mới đọc lại lịch sử" ⚠️
Lần đầu notification-service khởi động, `order.events` đã có 17 message từ các phase trước.

✅ Đã thấy: ngay khi khởi động, có **7 thông báo** cho các đơn cũ — kể cả đơn `a8d5372f…` tạo từ Phase 2 **hai ngày trước**:
```
📧 NOTIFY … [ORDER_CONFIRMED] Đơn hàng a8d5372f-… đã được xác nhận …
```
Nguyên nhân: group `notification-service` **chưa có offset** + `auto-offset-reset: earliest` → đọc từ đầu topic (retention 7 ngày).

| Lựa chọn | Hệ quả |
|---|---|
| `earliest` (hiện tại) | Không bỏ sót event nào — nhưng service mới gửi thông báo **muộn** cho đơn cũ |
| `latest` | Không spam lịch sử — nhưng event phát ra **trước lần commit offset đầu tiên** bị bỏ qua vĩnh viễn |
| `earliest` + bỏ qua event cũ hơn N giờ (dựa vào `occurredAt` trong envelope) | Thực tế hay dùng cho thông báo |
| Đặt offset ban đầu bằng tay trước khi deploy (`kafka-consumer-groups --reset-offsets --to-datetime`) | Kiểm soát hoàn toàn, nhưng là bước vận hành thủ công |

🔑 `auto-offset-reset` **chỉ áp dụng khi group chưa có offset** (lần đầu, hoặc offset hết hạn). Với inventory-service, `earliest` là đúng (phải giữ hàng cho mọi đơn). Với thông báo, tùy yêu cầu nghiệp vụ — đây là **quyết định sản phẩm**, không chỉ kỹ thuật.

Muốn tái hiện: tắt notification-service, xóa group, bật lại:
```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group notification-service
```
(Notification cũ đã có trong DB nhưng `processed_events` chặn trùng → **không** gửi lại. Thử xóa cả 2 bảng trong notificationdb để thấy lại toàn bộ.)

---

## Thí nghiệm 4 — Service phía sau chết, gateway làm gì?
Tắt order-service, gọi `curl -i http://localhost:8080/api/orders/<id>`.

Dự đoán: gateway trả lỗi **5xx** nhanh (connect-timeout 2s) thay vì treo. Các route khác (`/api/products`) vẫn chạy bình thường.
Bật lại order-service → route hoạt động lại ngay, không cần restart gateway (URL tĩnh, không cache trạng thái).

---

## Câu hỏi tự kiểm tra
1. Nếu lỡ đặt `group-id` của notification-service = `inventory-service` thì chuyện gì xảy ra?
2. `order.events.DLT` giờ nhận message lỗi từ 2 group. Làm sao biết message nào của ai để replay đúng chỗ?
3. Vì sao notification-service không cần bảng outbox?
4. Gateway có nên kiểm tra "sản phẩm còn hàng không" trước khi chuyển request tạo đơn? Vì sao?

<details>
<summary>Đáp án</summary>

1. Hai service thành **cùng 1 group** → chia nhau partition → mỗi `OrderCreated` chỉ đến 1 trong 2 → khoảng 2/3 đơn không được giữ hàng (PENDING mãi), phần còn lại không có thông báo.
2. Header `kafka_dlt-original-consumer-group` do `DeadLetterPublishingRecoverer` tự thêm (test `malformedMessageGoesToDltTaggedWithConsumerGroup`).
3. Nó không **phát** event nào — chỉ nhận. Outbox giải quyết dual-write khi *ghi DB + gửi Kafka*. (Nhưng gửi email thật là một kiểu "ghi ra ngoài" — xem ghi chú trong `NotificationService`.)
4. Không. Gateway không chứa nghiệp vụ; nếu gọi inventory để kiểm tra thì tạo **coupling đồng bộ** và vẫn có race condition (còn hàng lúc kiểm tra ≠ còn hàng lúc giữ). Kiểm tra tồn kho là việc của saga.
</details>
