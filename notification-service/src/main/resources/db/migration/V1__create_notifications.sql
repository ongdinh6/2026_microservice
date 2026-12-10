-- Thông báo đã "gửi" cho khách (Phase 4: gửi = ghi log; thật thì là email/SMS/push).
CREATE TABLE notifications (
    id          UUID          PRIMARY KEY,
    order_id    UUID          NOT NULL,
    customer_id UUID          NOT NULL,
    type        VARCHAR(30)   NOT NULL,        -- ORDER_CONFIRMED | ORDER_CANCELLED
    message     VARCHAR(500)  NOT NULL,
    created_at  TIMESTAMPTZ   NOT NULL
);
CREATE INDEX idx_notifications_order_id ON notifications (order_id);

-- Idempotent consumer — giống order/inventory. Không có bảng outbox: service này không phát event.
CREATE TABLE processed_events (
    event_id     UUID          PRIMARY KEY,
    consumer     VARCHAR(100)  NOT NULL,
    processed_at TIMESTAMPTZ   NOT NULL
);
