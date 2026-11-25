-- Flyway migration: chạy ĐÚNG 1 lần, theo thứ tự V1, V2, ...
-- ⚠️ Đã chạy rồi thì KHÔNG sửa file này nữa (Flyway lưu checksum) — muốn thay đổi schema → tạo V2__...sql
CREATE TABLE orders (
    id            UUID         PRIMARY KEY,
    customer_id   UUID         NOT NULL,
    product_id    UUID         NOT NULL,
    quantity      INT          NOT NULL CHECK (quantity > 0),
    status        VARCHAR(20)  NOT NULL,
    cancel_reason VARCHAR(100),
    created_at    TIMESTAMPTZ  NOT NULL,
    updated_at    TIMESTAMPTZ  NOT NULL,
    version       BIGINT       NOT NULL
);

CREATE INDEX idx_orders_customer_id ON orders (customer_id);
