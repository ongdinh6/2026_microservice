-- 1 đơn = tối đa 1 dòng (khóa chính order_id) → không thể thu tiền 2 lần cho 1 đơn, kể cả khi code có lỗi.
CREATE TABLE payments (
    order_id   UUID           PRIMARY KEY,
    amount     NUMERIC(15, 2) NOT NULL CHECK (amount >= 0),
    status     VARCHAR(20)    NOT NULL,        -- COMPLETED | FAILED | REFUNDED | CANCELLED
    created_at TIMESTAMPTZ    NOT NULL,
    updated_at TIMESTAMPTZ    NOT NULL,
    version    BIGINT         NOT NULL
);

-- Transactional Outbox: event được ghi vào bảng này TRONG CÙNG transaction với thay đổi nghiệp vụ.
-- OutboxRelay đọc các dòng NEW và gửi lên Kafka. Xem docs/03-patterns.md §2.
CREATE TABLE outbox_events (
    id             UUID          PRIMARY KEY,               -- = eventId trong envelope
    aggregate_type VARCHAR(50)   NOT NULL,                  -- 'Payment'
    aggregate_id   VARCHAR(100)  NOT NULL,                  -- orderId → Kafka key (KHÔNG phải productId)
    event_type     VARCHAR(100)  NOT NULL,                  -- 'PaymentCompleted'
    topic          VARCHAR(100)  NOT NULL,
    payload        TEXT          NOT NULL,                  -- JSON đúng từng byte sẽ gửi lên Kafka (dùng payload::jsonb để truy vấn)
    status         VARCHAR(20)   NOT NULL,                  -- NEW | SENT
    attempts       INT           NOT NULL DEFAULT 0,
    last_error     VARCHAR(500),
    created_at     TIMESTAMPTZ   NOT NULL,
    sent_at        TIMESTAMPTZ,
    correlation_id VARCHAR(64)
);
-- Relay luôn hỏi "các dòng NEW, cũ nhất trước" → index đúng thứ tự cột đó
CREATE INDEX idx_outbox_status_created ON outbox_events (status, created_at);

-- Idempotent Consumer: mỗi event chỉ được xử lý 1 lần. Xem docs/03-patterns.md §3.
CREATE TABLE processed_events (
    event_id     UUID          PRIMARY KEY,                 -- PK đảm bảo không thể chèn trùng
    consumer     VARCHAR(100)  NOT NULL,
    processed_at TIMESTAMPTZ   NOT NULL
);
