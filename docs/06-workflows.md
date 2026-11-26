# 06 — Workflows (quy trình làm việc hằng ngày)

## 0. Docker trên máy này (WSL2)

Docker Engine được cài **bên trong WSL2 Ubuntu** (không phải Docker Desktop). Port của container được WSL2 forward ra Windows,
nên ứng dụng Java chạy trên Windows vẫn kết nối `localhost:9092` / `localhost:5433` / `localhost:8090` bình thường.

**Cách chạy lệnh docker:**
- Dễ nhất: mở terminal **Ubuntu (WSL)**, `cd /mnt/d/Git-Workspace/2026_microservice`, rồi gõ `docker compose ...` như bình thường.
- Từ Git Bash trên Windows: `MSYS_NO_PATHCONV=1 wsl -e sh -c 'cd /mnt/d/Git-Workspace/2026_microservice && docker compose ps'`
  (`MSYS_NO_PATHCONV=1` để Git Bash không tự đổi `/mnt/d/...` thành đường dẫn Windows).
- Từ PowerShell: `wsl -e sh -c "cd /mnt/d/Git-Workspace/2026_microservice && docker compose ps"`

> ⚠️ **Bẫy đã gặp ở Phase 0:** WSL2 **tự tắt máy ảo** khi không còn terminal/tiến trình nào mở → mọi container bị dừng
> (exit code 143 = SIGTERM, log Postgres ghi `received fast shutdown request`).
> **Cách tránh:** luôn để **1 cửa sổ Ubuntu mở** trong lúc làm việc. Compose đã có `restart: unless-stopped`
> nên container tự chạy lại khi WSL/Docker khởi động lại.

> **Testcontainers dùng Docker Desktop**, không dùng Docker trong WSL: máy có 2 Docker engine. Compose → WSL; test → Docker Desktop (phải đang mở khi chạy `./mvnw verify`).
> **Đừng** chạy `docker compose up` trên Docker Desktop nữa — sẽ tranh port 9092/8090/5433 với stack trong WSL.

## 1. Docker compose (hạ tầng)

File thật: [docker-compose.yml](../docker-compose.yml) (có comment giải thích từng dòng) + [infra/postgres/init.sql](../infra/postgres/init.sql).

| Container | Image | Port host | Ghi chú |
|---|---|---|---|
| `kafka` | `apache/kafka:4.3.2` | 9092 | KRaft 1 node; trong docker network: `kafka:19092`; auto-create topic **tắt** |
| `kafka-ui` | `kafbat/kafka-ui:v1.5.1` | 8090 | Cluster tên `minishop-local` |
| `zipkin` | `openzipkin/zipkin:3.6.1` | 9411 | Phase 5: trace UI; in-memory (restart = mất trace) |
| `postgres` | `postgres:17-alpine` | **5433** | superuser `postgres/postgres`; 5432 trên Windows là PostgreSQL cài sẵn của máy |

Database & user (mỗi service 1 cặp, user chỉ CONNECT được vào DB của mình):

| Database | User / password |
|---|---|
| `orderdb` | `order_svc` / `order_svc` |
| `inventorydb` | `inventory_svc` / `inventory_svc` |
| `notificationdb` | `notification_svc` / `notification_svc` |

> `init.sql` chỉ chạy khi volume **trống**. Sửa file → `docker compose down -v` rồi up lại.

Lệnh hay dùng:
```bash
docker compose up -d --wait     # chạy và CHỜ tới khi healthy
docker compose ps               # trạng thái
docker compose logs -f kafka    # xem log
docker compose down             # dừng, giữ data
docker compose down -v          # dừng + xóa data (Kafka topics, Postgres)
```

## 2. Chạy local hằng ngày

```bash
docker compose up -d                  # 1. hạ tầng
docker compose ps                     #    kiểm tra healthy
./mvnw clean install -DskipTests      # 2. build (cần install common-events trước)
./mvnw -pl order-service spring-boot:run      # 3. mỗi service 1 terminal (hoặc chạy trong IntelliJ)
./mvnw -pl inventory-service spring-boot:run
./mvnw -pl notification-service spring-boot:run
./mvnw -pl api-gateway spring-boot:run
```
PowerShell: thay `./mvnw` bằng `.\mvnw.cmd`.

Smoke test:
```bash
curl -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" \
  -d '{"customerId":"11111111-1111-1111-1111-111111111111","productId":"<id từ seed>","quantity":1}'
curl http://localhost:8080/api/orders/<orderId>     # PENDING → vài trăm ms sau → CONFIRMED
```
Mở Kafka UI http://localhost:8090 → Topics → `order.events` → Messages.

Dừng: `docker compose down` (giữ data) / `docker compose down -v` (xóa sạch data).

## 2b. Mỗi phase một nhánh (để so sánh thay đổi)

Các nhánh **xếp chồng**: nhánh phase N được tạo từ nhánh phase N-1.
```
master = feature/p0-p2-foundation   Phase 0–2 (1 commit chung)
  └─ feature/p3-reliability          Phase 3
       └─ feature/p4-notification-gateway   Phase 4
            └─ feature/p5-observability     (tiếp theo)
```
So sánh:
```bash
git diff --stat feature/p3-reliability feature/p4-notification-gateway   # file nào đổi ở Phase 4
git diff feature/p3-reliability feature/p4-notification-gateway -- order-service   # chi tiết 1 module
git log --oneline --graph --all
```
IntelliJ: Git → Branches → chọn nhánh → **Compare with Current**. VS Code: extension GitLens → Compare References.

Bắt đầu phase mới: `git switch -c feature/p<N>-<mô-tả> feature/p<N-1>-…` (từ nhánh phase trước, **không** từ master).
Sửa lỗi của phase cũ: commit trên nhánh phase đó rồi `git rebase` các nhánh sau lên (hoặc chấp nhận sửa ở phase hiện tại và ghi chú).

## 3. Workflow thêm một tính năng

```
1. Đọc docs/00-roadmap.md → chọn task tiếp theo
2. Tạo branch feature/pX-...
3. Nếu có event mới/đổi event → cập nhật docs/04-event-catalog.md TRƯỚC (contract-first)
4. Code theo thứ tự: domain → application → api / messaging
5. Viết test: unit cho domain, integration (Testcontainers) cho Kafka flow
6. ./mvnw verify
7. Chạy thử end-to-end, xem Kafka UI
8. Tick checkbox trong roadmap, commit (Conventional Commits)
```

## 4. Workflow thêm event mới (contract-first)

Dùng skill `/add-kafka-event`. Tóm tắt:
1. Thêm vào `docs/04-event-catalog.md` (topic, payload, producer, consumers).
2. Thêm `record` vào `common-events`, đăng ký `@JsonSubTypes`, thêm vào `permits` của sealed interface.
3. `./mvnw -pl common-events install`.
4. Producer: ghi qua outbox trong use case.
5. Consumer: thêm `case` trong `switch` của listener + idempotency.
6. Integration test.

> ⚠️ Thêm subtype vào sealed interface → consumer cũ (chưa deploy lại) sẽ gặp type lạ → **phải cấu hình bỏ qua type lạ** hoặc deploy consumer trước producer. Quy tắc: **deploy consumer trước, producer sau.**

## 5. Workflow thêm service mới

Dùng skill `/add-microservice`. Checklist: module Maven, port riêng, database riêng, group-id riêng, route trên gateway, cập nhật `docs/01-architecture.md`.

## 6. Debug khi có sự cố

| Triệu chứng | Kiểm tra |
|---|---|
| Đơn kẹt PENDING | Bảng `outbox_events` có row NEW? → Kafka UI có message? → consumer group lag? → DLT có message? |
| Consumer không nhận gì | Đúng topic? `group-id`? `auto-offset-reset`? Service kết nối đúng `bootstrap-servers`? |
| Lỗi `UnknownHostException: kafka` | Service chạy trên host nhưng dùng cấu hình docker → dùng `localhost:9092` |
| Message lặp vô hạn trong log | Thiếu `ErrorHandlingDeserializer` / exception không retryable chưa khai báo |
| Stock bị giảm 2 lần | Idempotency chưa nằm cùng transaction |
| Consumer liên tục rebalance | Listener xử lý quá lâu → xem `max.poll.interval.ms` |

Chi tiết: skill `/kafka-troubleshoot`.
