-- Dữ liệu mẫu với ID cố định → dễ nhớ, dễ dùng trong requests.http và lab.
INSERT INTO products (id, name, available_quantity) VALUES
    ('aaaaaaaa-0000-0000-0000-000000000001', 'Mechanical Keyboard', 10),   -- còn nhiều hàng
    ('aaaaaaaa-0000-0000-0000-000000000002', 'Wireless Mouse',       3),   -- sắp hết: đặt 4 → bị từ chối
    ('aaaaaaaa-0000-0000-0000-000000000003', '4K Monitor',           0);   -- hết hàng: luôn bị từ chối
