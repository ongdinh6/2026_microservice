-- Phase 5: correlationId đi cùng event qua outbox → relay gắn vào Kafka header + log của relay.
-- (Giá trị cũng có trong payload JSON; cột riêng để truy vấn/log nhanh mà không phải parse JSON.)
ALTER TABLE outbox_events ADD COLUMN correlation_id VARCHAR(64);
