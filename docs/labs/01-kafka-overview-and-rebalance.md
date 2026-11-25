# Lab 01 — Kafka tổng quan & thực hành Rebalance

> Thời gian: ~45 phút. Không cần viết code Java — chỉ dùng terminal + Kafka UI.
> Mọi lệnh trong lab đã được chạy thử trên Kafka 4.3.2 của dự án (2026-11-24).

---

## Phần A — Bức tranh tổng quan: Kafka trong Mini-Shop

### A1. Kafka là gì, nói 1 câu
Kafka là một **cuốn sổ ghi chép (log) dùng chung**: service nào có chuyện xảy ra thì **ghi thêm một dòng vào cuối sổ**;
service nào quan tâm thì **tự đọc sổ theo tốc độ của mình** và tự nhớ mình đã đọc tới dòng nào.

So sánh với gọi REST:
- **REST** = gọi điện thoại: order-service phải chờ inventory-service nhấc máy. inventory chết → order cũng lỗi.
- **Kafka** = để lại tin nhắn: order-service ghi xong là xong việc. inventory chết 1 tiếng → bật lại đọc tiếp, không mất gì.

### A2. Kafka trong dự án (khi hoàn thành Phase 4)

```mermaid
flowchart LR
    subgraph Producers
        OS[order-service]
        IS2[inventory-service]
    end

    subgraph Kafka["Kafka broker (container 'kafka')"]
        subgraph T1["topic: order.events"]
            P0[P0] --- P1[P1] --- P2[P2]
        end
        subgraph T2["topic: inventory.events"]
            Q0[P0] --- Q1[P1] --- Q2[P2]
        end
    end

    OS -- "key = orderId" --> T1
    IS2 -- "key = orderId" --> T2

    subgraph G1["group: inventory-service"]
        I1[instance 1]
        I2[instance 2]
    end
    subgraph G2["group: notification-service"]
        N1[instance 1]
    end
    subgraph G3["group: order-service"]
        O1[instance 1]
    end

    T1 --> G1
    T1 --> G2
    T2 --> G3
```

### A3. Từ điển: khái niệm ↔ thứ cụ thể trong dự án

| Khái niệm | Hiểu đơn giản | Trong Mini-Shop |
|---|---|---|
| **Broker** | Server Kafka lưu dữ liệu | Container `kafka` (1 broker) |
| **Topic** | Một cuốn sổ theo chủ đề | `order.events`, `inventory.events` |
| **Partition** | Sổ được chia thành nhiều **trang song song**; mỗi trang ghi nối tiếp | Mỗi topic 3 partitions (P0, P1, P2) |
| **Offset** | Số thứ tự dòng trong 1 partition | `order.events` P2 offset 5 = dòng thứ 6 của trang P2 |
| **Key** | Quyết định ghi vào trang nào: `hash(key) % 3` | `orderId` → mọi event của 1 đơn vào **cùng 1 partition** |
| **Producer** | Người ghi sổ | order-service ghi `OrderCreated`; inventory-service ghi `InventoryReserved` |
| **Consumer** | Người đọc sổ | `@KafkaListener` trong service |
| **Consumer group** | Một **đội** đọc sổ; các thành viên **chia nhau** partition; mỗi đội có "bookmark" riêng | group-id = tên service: `inventory-service`, `notification-service` |
| **Committed offset** | Bookmark của đội: "đã đọc xong tới đâu" | Lưu trong topic nội bộ `__consumer_offsets` |
| **Lag** | Số dòng đội chưa đọc = cuối sổ − bookmark | Lag tăng = consumer chậm hoặc chết |
| **Rebalance** | Đội **chia lại** partition khi có người vào/ra | Deploy thêm instance, instance crash, restart |

### A4. Ba quy tắc vàng của consumer group
1. **Trong 1 group, 1 partition chỉ do đúng 1 consumer đọc** → đảm bảo thứ tự trong partition.
2. **Một consumer có thể đọc nhiều partition.** 3 partitions + 1 consumer → nó đọc cả 3.
3. **Khác group = đọc độc lập toàn bộ.** inventory-service và notification-service **đều** nhận mọi `OrderCreated`, mỗi bên một bookmark riêng.

⇒ Số consumer **có ích tối đa** trong 1 group = **số partition**. Thừa thì ngồi chơi.

### A5. Vì sao Rebalance quan trọng với dự án?
- Mỗi lần **deploy** (tắt instance cũ, bật instance mới) → rebalance.
- Trong lúc rebalance (giao thức classic), cả group **tạm dừng đọc**.
- Message đang xử lý dở mà chưa commit offset → sau rebalance **consumer khác đọc lại** → **trùng lặp** ⇒ lý do bắt buộc **idempotent consumer** (Phase 3).
- Listener xử lý quá lâu (> `max.poll.interval.ms` = 5 phút) → bị đá khỏi group → rebalance → lại trùng.

---

## Phần B — Thực hành Rebalance

### B0. Chuẩn bị

**Mở Kafka UI:** http://localhost:8090 → cluster `minishop-local`.

**Mở 4 cửa sổ terminal Ubuntu (WSL)** — đặt tên trong đầu:

| Terminal | Vai trò | Tương đương trong dự án |
|---|---|---|
| T1 | Producer (gõ message) | order-service |
| T2 | consumer-A | inventory-service instance 1 |
| T3 | consumer-B | inventory-service instance 2 |
| T4 | Quan sát (describe group) | Bạn = người vận hành |

Mở cửa sổ Ubuntu: Start menu → **Ubuntu**, hoặc gõ `wsl` trong PowerShell.
> ⚠️ Giữ ít nhất 1 cửa sổ Ubuntu mở suốt buổi — đóng hết thì WSL tắt, Kafka tắt theo.

**Trong CẢ 4 terminal**, dán dòng này (tạo lệnh tắt `k` cho đỡ gõ dài):
```bash
k() { docker exec -it kafka /opt/kafka/bin/kafka-$1.sh --bootstrap-server localhost:9092 "${@:2}"; }
```
Ví dụ `k topics --list` = `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`.

**T4 — tạo topic cho lab** (3 partitions, giống `order.events`):
```bash
k topics --create --topic lab.orders --partitions 3 --replication-factor 1
k topics --describe --topic lab.orders
```
Kết quả: 3 dòng `Partition: 0/1/2`. Cảnh báo `WARNING: ... period ('.') or underscore ('_')` là vô hại (dự án chỉ dùng dấu chấm).

---

### B1. Một consumer đọc cả 3 partition

**T2 — consumer-A:**
```bash
k console-consumer --topic lab.orders --group lab-group \
  --consumer-property client.id=consumer-A \
  --formatter-property print.key=true --formatter-property print.partition=true
```
(Terminal sẽ "đứng" chờ message — đúng như vậy.)

**T4 — xem ai đang giữ partition nào:**
```bash
k consumer-groups --describe --group lab-group --members --verbose
```
✅ Kỳ vọng: 1 dòng `consumer-A`, `#PARTITIONS = 3`, `ASSIGNMENT = lab.orders:0,1,2`.

**T1 — producer, gửi message có key** (định dạng `key:value`, Enter để gửi từng dòng):
```bash
k console-producer --topic lab.orders --reader-property parse.key=true --reader-property key.separator=:
```
Gõ lần lượt:
```
order-A:created
order-B:created
order-C:created
order-A:paid
order-D:created
order-E:created
```
✅ T2 hiện tất cả, kèm `Partition:x`. Ghi lại: **order-A luôn ở partition nào?** (lần thử trước: `order-A` → P2, `order-B`/`order-C` → P0).
Thử thêm key `order-F`, `order-G`... đến khi thấy có key vào `Partition:1`. Ghi lại bảng key → partition của bạn.

🔍 **Kafka UI:** Topics → `lab.orders` → tab **Messages** → thấy cột Partition, Offset, Key.

---

### B2. Thêm consumer thứ 2 → REBALANCE lần 1

**T3 — consumer-B** (cùng `--group lab-group`):
```bash
k console-consumer --topic lab.orders --group lab-group \
  --consumer-property client.id=consumer-B \
  --formatter-property print.key=true --formatter-property print.partition=true
```

**T4:**
```bash
k consumer-groups --describe --group lab-group --members --verbose
```
✅ Kỳ vọng (đã chạy thử):
```
CLIENT-ID    #PARTITIONS   ASSIGNMENT
consumer-A   2             lab.orders:0,1
consumer-B   1             lab.orders:2
```
→ Kafka đã **chia lại** 3 partition cho 2 consumer. Đó là **rebalance**.

**T1 — gửi tiếp:**
```
order-A:shipped
order-B:paid
order-C:paid
```
✅ Quan sát: `order-A` (P2) giờ hiện ở **T3 (consumer-B)**, `order-B`, `order-C` (P0) hiện ở **T2 (consumer-A)**.
**Mỗi message chỉ hiện ở ĐÚNG 1 terminal** — cùng group thì chia nhau, không nhân đôi.

💡 **Ý nghĩa cho dự án:** chạy 2 instance inventory-service → tải được chia đôi, và mọi event của *cùng 1 đơn* luôn do *cùng 1 instance* xử lý theo đúng thứ tự.

---

### B3. Nhiều consumer hơn partition → có consumer ngồi chơi

Mở thêm 2 consumer chạy ngầm (không cần terminal riêng) — **T4:**
```bash
for c in C D; do docker exec -d kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic lab.orders --group lab-group \
  --consumer-property client.id=consumer-$c; done
sleep 5
k consumer-groups --describe --group lab-group --members --verbose
```
✅ Kỳ vọng: 4 consumer nhưng chỉ 3 partition → **1 consumer có `#PARTITIONS = 0`** (ngồi chơi).

💡 **Ý nghĩa:** muốn scale inventory-service lên 6 instance → phải tăng partition lên ≥ 6 trước. Partition là **giới hạn song song**.

Dừng 2 consumer ngầm (graceful):
```bash
docker exec kafka pkill -f "client.id=consumer-C"; docker exec kafka pkill -f "client.id=consumer-D"
```

---

### B4. Consumer rời đi "lịch sự" → rebalance NGAY

**T3:** bấm **Ctrl+C** (consumer-B gửi thông báo "tôi rời nhóm" cho broker).

**T4** (chạy ngay):
```bash
k consumer-groups --describe --group lab-group --members --verbose
```
✅ Kỳ vọng: chỉ còn `consumer-A` giữ `0,1,2` — **gần như tức thì**.

💡 **Ý nghĩa:** đây là **deploy/shutdown bình thường**. Spring Boot tắt có trật tự (graceful shutdown) → consumer rời nhóm sạch sẽ → rebalance nhanh.

---

### B5. Consumer CHẾT ĐỘT NGỘT → broker phải chờ ~45 giây ⭐ (thí nghiệm quan trọng nhất)

**T3 — bật lại consumer-B** (dùng lại lệnh ở B2). Chờ T4 thấy A và B chia partition như B2.

**T4 — giết consumer-B kiểu "rút điện"** (`kill -9`: không kịp chào tạm biệt):
```bash
docker exec kafka pkill -9 -f "client.id=consumer-B"
k consumer-groups --describe --group lab-group --members
```
✅ Kỳ vọng: **consumer-B VẪN còn trong danh sách** — broker chưa biết nó đã chết!

**T1 — trong lúc này gửi tiếp vài message cho partition của B:**
```
order-A:refunded
order-A:closed
```
→ **Không terminal nào hiện** 2 message này.

**T4 — xem lag:**
```bash
k consumer-groups --describe --group lab-group
```
✅ Partition 2 có `LAG = 2` — message đang **chờ**, không mất.

**Chờ ~45 giây**, chạy lại:
```bash
k consumer-groups --describe --group lab-group --members
```
✅ consumer-B biến mất, consumer-A giữ cả 3 partition, và **T2 hiện ra `order-A:refunded`, `order-A:closed`**. Lag về 0.

💡 **Ý nghĩa:**
- Broker phát hiện consumer chết nhờ **heartbeat**. Hết `session.timeout.ms` (mặc định **45s**) không nghe heartbeat → coi là chết → rebalance.
- Trong 45s đó, partition của consumer chết **đứng yên** → đơn hàng bị chậm, nhưng **không mất**.
- Nếu consumer chết khi đang xử lý dở message (chưa commit offset) → consumer mới sẽ **đọc lại message đó** ⇒ đây chính là nguồn gốc của message trùng ⇒ **idempotent consumer** (Phase 3).

---

### B6. Group khác → nhận lại TOÀN BỘ (broadcast)

**T3 — một "đội" mới** đóng vai notification-service:
```bash
k console-consumer --topic lab.orders --group lab-notify --from-beginning \
  --consumer-property client.id=notify-1 \
  --formatter-property print.key=true --formatter-property print.partition=true
```
✅ Kỳ vọng: T3 hiện **tất cả** message từ đầu, dù `lab-group` đã đọc rồi.

💡 **Ý nghĩa:** đọc **không xóa** message. Mỗi group có bookmark riêng. Thêm notification-service vào dự án **không cần sửa** order-service.

🔍 **Kafka UI:** menu **Consumers** → thấy 2 group `lab-group`, `lab-notify`, mỗi group có offset và lag riêng.

Bấm Ctrl+C ở T3 rồi **chạy lại đúng lệnh trên** (vẫn có `--from-beginning`):
✅ **Không** hiện lại message cũ — vì group `lab-notify` đã có bookmark, `--from-beginning` chỉ áp dụng cho group **chưa từng commit** (tương đương `auto-offset-reset=earliest` trong Spring).

---

### B7. (Nâng cao, tùy chọn) Giao thức rebalance mới của Kafka 4

Từ Kafka 4.0 có giao thức group mới (KIP-848, `group.protocol=consumer`): **broker** tính toán phân chia và rebalance **từng phần** — consumer không bị dừng toàn bộ như giao thức `classic` cũ.

Tắt hết consumer ở T2/T3, rồi chạy ở T2 và T3 (đổi `client.id` thành `new-A`, `new-B`):
```bash
k console-consumer --topic lab.orders --group lab-group-v2 \
  --consumer-property client.id=new-A --consumer-property group.protocol=consumer \
  --formatter-property print.key=true --formatter-property print.partition=true
```
**T4:**
```bash
k consumer-groups --describe --group lab-group-v2 --members --verbose
```
✅ Có thêm cột `CURRENT-EPOCH`/`TARGET-ASSIGNMENT` — broker đang điều phối. (Với giao thức classic các cột này là `-`.)
Spring Kafka cũng bật được bằng `spring.kafka.consumer.properties.group.protocol: consumer`. Dự án tạm dùng mặc định (classic) — biết là có lựa chọn này.

---

### B8. Dọn dẹp
Ctrl+C ở T1, T2, T3. Sau đó **T4:**
```bash
docker exec kafka pkill -f "ConsoleConsumer" 2>/dev/null
k topics --delete --topic lab.orders
for g in lab-group lab-notify lab-group-v2; do k consumer-groups --delete --group $g; done
```

---

## Phần C — Tổng kết

| Thí nghiệm | Bạn thấy | Bài học cho Mini-Shop |
|---|---|---|
| B1 | 1 consumer giữ 3 partition | 1 instance vẫn xử lý được mọi đơn |
| B1 | Cùng key → cùng partition | `key = orderId` để giữ thứ tự event của 1 đơn |
| B2 | Thêm consumer → chia lại partition | Scale out bằng cách chạy thêm instance |
| B3 | Consumer thứ 4 có 0 partition | Song song tối đa = số partition |
| B4 | Ctrl+C → rebalance ngay | Graceful shutdown khi deploy |
| B5 | kill -9 → chờ 45s, lag tăng, rồi consumer khác xử lý | Không mất message, nhưng **có thể trùng** → idempotency |
| B6 | Group khác đọc lại từ đầu | Pub/sub: thêm service mới không sửa producer |

## Câu hỏi tự kiểm tra
1. `order.events` có 3 partitions. Bạn chạy 5 instance inventory-service. Bao nhiêu instance thực sự làm việc?
2. Ở B5, nếu consumer-B đang xử lý `order-A:paid` (đã giảm stock trong DB nhưng **chưa commit offset**) thì bị kill -9. Chuyện gì xảy ra với stock sau khi consumer-A tiếp quản? Cách nào ngăn điều đó?
3. Tại sao notification-service phải có group-id **khác** inventory-service? Nếu lỡ đặt trùng thì sao?
4. Nếu order-service gửi event **không có key**, `OrderCreated` và `OrderCancelled` của cùng 1 đơn có thể bị xử lý sai thứ tự không? Vì sao?

<details>
<summary>Đáp án</summary>

1. **3** instance làm việc, 2 instance ngồi chơi (`#PARTITIONS = 0`).
2. Offset chưa commit → consumer-A đọc lại `order-A:paid` → **giảm stock lần 2**. Ngăn bằng **idempotent consumer**: lưu `eventId` vào `processed_events` trong cùng transaction với việc giảm stock (docs/03-patterns.md §3).
3. Group khác nhau thì mỗi service nhận **toàn bộ** event. Nếu đặt trùng group, 2 service sẽ **chia nhau** event → mỗi `OrderCreated` chỉ đến 1 trong 2 service → một nửa số đơn không được giữ hàng, nửa kia không có thông báo.
4. **Có.** Không có key thì message được rải sang các partition khác nhau. Các partition được đọc song song, không có thứ tự giữa chúng → `OrderCancelled` có thể được xử lý **trước** `OrderCreated`.
</details>
