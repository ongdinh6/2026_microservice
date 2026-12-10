package com.minishop.order.domain;

import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Spring Data tự sinh implementation (save, findById, ...) lúc runtime. */
public interface OrderRepository extends JpaRepository<Order, UUID> {

    @Query("""
            SELECT o.id FROM Order o
            WHERE o.status = com.minishop.order.domain.OrderStatus.PENDING AND o.createdAt < :before
            ORDER BY o.createdAt
            """)
    List<UUID> findPendingIdsCreatedBefore(@Param("before") Instant before, Limit limit);
}
