-- Phase 6: job timeout hỏi "đơn PENDING nào cũ hơn N phút?" mỗi 30s.
-- Partial index: chỉ chứa đơn PENDING (rất ít) → nhỏ và nhanh dù bảng orders có hàng triệu dòng.
CREATE INDEX idx_orders_pending_created ON orders (created_at) WHERE status = 'PENDING';
