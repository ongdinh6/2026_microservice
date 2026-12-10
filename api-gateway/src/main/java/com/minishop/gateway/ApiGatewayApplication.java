package com.minishop.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * API Gateway: toàn bộ cấu hình định tuyến nằm trong application.yml — không cần viết Java.
 * Xem route đang chạy: GET http://localhost:8080/actuator/gateway/routes
 */
@SpringBootApplication
public class ApiGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(ApiGatewayApplication.class, args);
    }
}
