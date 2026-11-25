package com.minishop.order;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Testcontainers: mỗi lần chạy test, khởi động 1 Postgres THẬT, sạch, trong Docker.
 * {@code @ServiceConnection} → Spring Boot tự lấy URL/user/password của container để cấu hình DataSource
 * (không cần viết spring.datasource.* cho test).
 *
 * <p>Cùng version với docker-compose (postgres:17-alpine) → test sát với môi trường chạy thật.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    @Bean
    @ServiceConnection
    PostgreSQLContainer postgresContainer() {
        return new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));
    }
}
