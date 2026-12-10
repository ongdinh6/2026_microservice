-- Phase 6: giá bán (để tính tiền) + sổ giữ hàng (để biết phải hoàn bao nhiêu khi đơn bị hủy)
ALTER TABLE products ADD COLUMN price NUMERIC(15, 2) NOT NULL DEFAULT 0 CHECK (price >= 0);
ALTER TABLE products ALTER COLUMN price DROP DEFAULT;

UPDATE products SET price = 1500000 WHERE id = 'aaaaaaaa-0000-0000-0000-000000000001';   -- Mechanical Keyboard
UPDATE products SET price =  500000 WHERE id = 'aaaaaaaa-0000-0000-0000-000000000002';   -- Wireless Mouse
UPDATE products SET price = 7000000 WHERE id = 'aaaaaaaa-0000-0000-0000-000000000003';   -- 4K Monitor

-- 1 đơn = tối đa 1 dòng. Đơn bị hủy mà CHƯA từng giữ hàng cũng có 1 dòng (CANCELLED, quantity 0):
-- nếu OrderCreated đến sau (vd replay từ DLT) thì không giữ hàng cho đơn đã chết.
CREATE TABLE reservations (
    order_id   UUID         PRIMARY KEY,
    product_id UUID,
    quantity   INT          NOT NULL CHECK (quantity >= 0),
    status     VARCHAR(20)  NOT NULL,          -- RESERVED | RELEASED | CANCELLED
    created_at TIMESTAMPTZ  NOT NULL
);
