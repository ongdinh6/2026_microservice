-- Chỉ chạy khi volume pg-data còn TRỐNG (lần đầu). Sửa file này → `docker compose down -v` rồi up lại.
-- Database per service: mỗi service có database + user riêng → không thể "lỡ tay" truy cập DB của service khác.

CREATE USER order_svc        WITH PASSWORD 'order_svc';
CREATE USER inventory_svc    WITH PASSWORD 'inventory_svc';
CREATE USER notification_svc WITH PASSWORD 'notification_svc';

CREATE DATABASE orderdb        OWNER order_svc;
CREATE DATABASE inventorydb    OWNER inventory_svc;
CREATE DATABASE notificationdb OWNER notification_svc;

-- Chặn user khác kết nối vào database không phải của mình
REVOKE CONNECT ON DATABASE orderdb        FROM PUBLIC;
REVOKE CONNECT ON DATABASE inventorydb    FROM PUBLIC;
REVOKE CONNECT ON DATABASE notificationdb FROM PUBLIC;
GRANT  CONNECT ON DATABASE orderdb        TO order_svc;
GRANT  CONNECT ON DATABASE inventorydb    TO inventory_svc;
GRANT  CONNECT ON DATABASE notificationdb TO notification_svc;
