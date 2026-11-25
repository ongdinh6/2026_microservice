CREATE TABLE products (
    id                 UUID         PRIMARY KEY,
    name               VARCHAR(200) NOT NULL,
    available_quantity INT          NOT NULL CHECK (available_quantity >= 0)
);
