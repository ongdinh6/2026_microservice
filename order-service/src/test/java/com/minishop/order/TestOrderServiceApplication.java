package com.minishop.order;

import org.springframework.boot.SpringApplication;

/**
 * Chạy order-service với Postgres do Testcontainers tạo (không cần docker compose).
 * Tiện khi muốn thử nhanh với DB sạch. Chạy class này từ IntelliJ (Run main). Cần Docker truy cập được.
 */
public class TestOrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.from(OrderServiceApplication::main)
                .with(TestcontainersConfiguration.class)
                .run(args);
    }
}
