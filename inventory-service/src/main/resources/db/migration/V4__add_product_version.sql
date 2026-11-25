-- Phase 3 — Optimistic locking: Hibernate thêm "WHERE version = ?" vào mọi UPDATE products.
-- 2 transaction cùng trừ kho 1 sản phẩm: transaction commit sau thấy version đã đổi → OptimisticLockException
-- → rollback → DefaultErrorHandler retry → đọc lại tồn kho mới → không còn "lost update".
ALTER TABLE products ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
