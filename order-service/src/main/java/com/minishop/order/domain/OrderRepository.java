package com.minishop.order.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/** Spring Data tự sinh implementation (save, findById, ...) lúc runtime. */
public interface OrderRepository extends JpaRepository<Order, UUID> {
}
