# 02 — Kafka: những gì cần biết cho dự án này

Không cần biết hết Kafka. Đây là **phần tối thiểu** để code đúng.

## 1. Khái niệm cốt lõi

| Khái niệm | Hiểu đơn giản | Trong dự án |
|---|---|---|
| **Broker** | 1 server Kafka | 1 broker trong docker compose |
| **KRaft** | Chế độ Kafka tự quản lý metadata, **không cần Zookeeper** (Kafka 4.x bắt buộc) | `KAFKA_PROCESS_ROLES=broker,controller` |
| **Topic** | "Bảng log" chứa message cùng chủ đề | `order.events`, `inventory.events` |
| **Partition** | Topic được chia nhỏ thành N log song song. **Thứ tự chỉ đảm bảo trong 1 partition** | 3 partitions / topic |
| **Offset** | Số thứ tự của message trong partition | Consumer commit offset để nhớ "đọc đến đâu" |
| **Key** | Quyết định message vào partition nào: `hash(key) % partitions` | **key = orderId** |
| **Producer** | Gửi message | `KafkaTemplate` |
| **Consumer group** | Nhóm consumer chia nhau partition. 1 partition → tối đa 1 consumer trong group | `group-id = <tên-service>` |
| **Retention** | Message được giữ lại theo thời gian (mặc định 7 ngày), **đọc xong không bị xóa** | Có thể replay lại event |

```
topic: order.events (3 partitions)

P0: [m0][m1][m2][m3] ...        ← consumer A (inventory-service, instance 1)
P1: [m0][m1] ...                ← consumer B (inventory-service, instance 2)
P2: [m0][m1][m2] ...            ← consumer B

Cùng lúc, notification-service (group khác) đọc LẠI toàn bộ 3 partition từ đầu, độc lập.
```

> 🔑 **Key note 1 — Key quyết định thứ tự:** Mọi event của cùng 1 đơn hàng dùng **cùng key = orderId**
> → vào cùng partition → được xử lý **đúng thứ tự** (`OrderCreated` trước `OrderCancelled`).
> Nếu không set key (null), message được rải đều → **mất thứ tự**.

> 🔑 **Key note 2 — Consumer group = pub/sub + load balancing:**
> - Khác group → mỗi group nhận **toàn bộ** message (broadcast). inventory & notification đều nhận `OrderCreated`.
> - Cùng group → các instance **chia nhau** message (scale out).
> - Số instance hữu ích tối đa = số partition. 3 partitions + 5 instances → 2 instance ngồi chơi.

## 2. Delivery semantics

| Semantic | Ý nghĩa | Dùng? |
|---|---|---|
| at-most-once | Có thể mất, không bao giờ trùng | ❌ |
| **at-least-once** | Không mất, **có thể trùng** | ✅ **Mặc định của dự án** |
| exactly-once | Không mất, không trùng | Chỉ đúng trong phạm vi Kafka→Kafka; khi có DB thì vẫn cần idempotency |

→ Vì vậy: **producer** cấu hình chống mất, **consumer** tự chống trùng (idempotent consumer).

## 3. Cấu hình quan trọng (và lý do)

### Producer
```yaml
spring.kafka.producer:
  key-serializer: org.apache.kafka.common.serialization.StringSerializer
  acks: all                 # chờ tất cả replica in-sync xác nhận → không mất message
  properties:
    enable.idempotence: true   # (mặc định true từ Kafka 3) chống trùng khi producer retry
    linger.ms: 5               # gom batch nhẹ, tăng throughput
```

### Consumer
```yaml
spring.kafka.consumer:
  group-id: inventory-service      # = tên service
  auto-offset-reset: earliest      # group mới đọc từ đầu (không bỏ sót event cũ)
  enable-auto-commit: false        # để Spring commit sau khi listener xử lý XONG
spring.kafka.listener:
  ack-mode: record                 # commit sau mỗi record (dễ hiểu khi học; batch nhanh hơn)
  concurrency: 3                   # ≤ số partition
```

> 🔑 **Key note 3 — Commit SAU khi xử lý:** Nếu commit offset trước rồi mới xử lý mà service crash → message mất.
> Spring Kafka (auto-commit=false) commit **sau khi** method `@KafkaListener` return thành công.
> Nếu method ném exception → không commit → `DefaultErrorHandler` retry.

## 4. Rebalance

Khi 1 consumer join/leave group, Kafka **chia lại partition** (rebalance). Trong lúc đó consumer tạm dừng.
- Listener xử lý quá lâu (> `max.poll.interval.ms`, mặc định 5 phút) → bị coi là chết → rebalance → message bị xử lý lại bởi consumer khác.
- ⇒ Listener phải **nhanh**; việc nặng thì tách ra. Và lại một lần nữa: phải **idempotent**.

## 5. Lệnh CLI hay dùng (chạy trong container `kafka`)

```bash
# Liệt kê topic
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Tạo topic
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic order.events --partitions 3 --replication-factor 1

# Xem chi tiết topic (partition, leader)
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic order.events

# Đọc message kèm key, partition, header
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic order.events --from-beginning \
  --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.headers=true

# Gửi message tay (định dạng key:value)
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic order.events --reader-property parse.key=true --reader-property key.separator=:

# Xem lag của consumer group
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group inventory-service

# Reset offset để replay (consumer phải đang TẮT)
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group inventory-service --topic order.events --reset-offsets --to-earliest --execute
```

> Trên Windows dùng Git Bash: thêm `winpty` trước `docker exec -it` nếu gặp lỗi TTY, hoặc bỏ `-it` khi không cần nhập.

## 6. Listener nội bộ vs bên ngoài (hay gây lỗi kết nối!)

```
Service chạy trên máy host (IntelliJ)   → bootstrap-servers: localhost:9092
Service chạy trong docker compose        → bootstrap-servers: kafka:19092
```
Kafka trả về **advertised listener** cho client. Cấu hình sai → client kết nối được lần đầu rồi treo/timeout.
Dự án dùng 2 listener (`PLAINTEXT_HOST` cho host, `PLAINTEXT` cho network docker) — xem compose trong [06-workflows.md](06-workflows.md).
