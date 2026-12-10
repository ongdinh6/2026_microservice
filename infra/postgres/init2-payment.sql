-- Phase 6: database cho payment-service. Volume trống → Postgres tự chạy file này sau init.sql.
-- Volume ĐÃ có dữ liệu → chạy tay 1 lần (không cần xóa data):
--   docker exec -i postgres psql -U postgres < infra/postgres/init2-payment.sql
CREATE USER payment_svc WITH PASSWORD 'payment_svc';
CREATE DATABASE paymentdb OWNER payment_svc;
REVOKE CONNECT ON DATABASE paymentdb FROM PUBLIC;
GRANT  CONNECT ON DATABASE paymentdb TO payment_svc;
