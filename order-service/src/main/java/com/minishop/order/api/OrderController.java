package com.minishop.order.api;

import com.minishop.order.api.dto.CreateOrderRequest;
import com.minishop.order.api.dto.OrderResponse;
import com.minishop.order.application.OrderService;
import com.minishop.order.domain.Order;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;
import java.util.UUID;

/** Controller "mỏng": nhận request → gọi use case → map kết quả. Không chứa logic nghiệp vụ. */
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /**
     * Trả 202 Accepted (không phải 201 Created) vì đơn mới chỉ ở trạng thái PENDING:
     * việc giữ hàng sẽ xảy ra BẤT ĐỒNG BỘ ở inventory-service (Phase 2). Client theo dõi qua header Location.
     */
    @PostMapping
    public ResponseEntity<OrderResponse> create(@Valid @RequestBody CreateOrderRequest request) {
        Order order = orderService.create(request.toCommand());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}").buildAndExpand(order.getId()).toUri();
        return ResponseEntity.accepted().location(location).body(OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    public OrderResponse get(@PathVariable UUID id) {
        return OrderResponse.from(orderService.get(id));
    }
}
