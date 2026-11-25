package com.minishop.order.domain;

import com.minishop.order.TestcontainersConfiguration;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.context.annotation.Import;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * JPA slice test với Postgres thật (Testcontainers):
 * - Flyway chạy V1 → Hibernate validate schema khớp entity (sai tên cột là test fail ngay).
 * - Kiểm tra mapping enum, UUID, @Version.
 *
 * <p>{@code disabledWithoutDocker = true}: không có Docker thì test bị SKIP (không fail).
 */
@DataJpaTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)   // dùng Postgres container, không thay bằng H2
@Import(TestcontainersConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class OrderRepositoryTest {

    @Autowired
    OrderRepository repository;

    @Autowired
    EntityManager em;

    @Test
    void savesAndLoadsOrder() {
        Order order = repository.save(Order.create(UUID.randomUUID(), UUID.randomUUID(), 3));
        em.flush();
        em.clear();   // xóa cache cấp 1 → lần đọc sau thật sự đi xuống DB

        Order loaded = repository.findById(order.getId()).orElseThrow();
        assertThat(loaded.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(loaded.getQuantity()).isEqualTo(3);
        assertThat(loaded.getVersion()).isZero();
    }

    @Test
    void versionIncrementsOnUpdate() {
        Order order = repository.save(Order.create(UUID.randomUUID(), UUID.randomUUID(), 1));
        em.flush();

        order.confirm();
        em.flush();
        em.clear();

        Order loaded = repository.findById(order.getId()).orElseThrow();
        assertThat(loaded.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        assertThat(loaded.getVersion()).isEqualTo(1L);
    }
}
