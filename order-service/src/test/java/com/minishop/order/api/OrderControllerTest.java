package com.minishop.order.api;

import com.minishop.order.application.CreateOrderCommand;
import com.minishop.order.application.OrderNotFoundException;
import com.minishop.order.application.OrderService;
import com.minishop.order.domain.Order;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.assertj.MockMvcTester;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Web slice test: chỉ khởi động tầng MVC (controller, validation, exception handler, JSON).
 * OrderService bị thay bằng mock → không cần DB, không cần Docker.
 */
@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    MockMvcTester mvc;

    @MockitoBean
    OrderService orderService;

    @Test
    void createReturns202WithLocationAndPendingStatus() {
        UUID customerId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        Order order = Order.create(customerId, productId, 2);
        when(orderService.create(any(CreateOrderCommand.class))).thenReturn(order);

        var result = mvc.post().uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"customerId":"%s","productId":"%s","quantity":2}
                        """.formatted(customerId, productId))
                .exchange();   // gửi request 1 LẦN; nếu bỏ .exchange(), mỗi assertThat(...) sẽ gửi lại request

        assertThat(result).hasStatus(HttpStatus.ACCEPTED);
        assertThat(result).headers().hasValue("Location", "http://localhost/api/orders/" + order.getId());
        assertThat(result).bodyJson().extractingPath("$.status").isEqualTo("PENDING");
        assertThat(result).bodyJson().extractingPath("$.id").isEqualTo(order.getId().toString());
        verify(orderService).create(new CreateOrderCommand(customerId, productId, 2));
    }

    @Test
    void createWithInvalidBodyReturns400ProblemDetailListingFields() {
        var result = mvc.post().uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"customerId":"%s","quantity":0}
                        """.formatted(UUID.randomUUID()))
                .exchange();

        assertThat(result).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(result).hasContentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(result).bodyJson().extractingPath("$.title").isEqualTo("Validation failed");
        assertThat(result).bodyJson().extractingPath("$.errors.productId").isNotNull();
        assertThat(result).bodyJson().extractingPath("$.errors.quantity").isNotNull();
        verify(orderService, never()).create(any());
    }

    @Test
    void createWithMalformedJsonReturns400() {
        var result = mvc.post().uri("/api/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{ not json")
                .exchange();

        assertThat(result).hasStatus(HttpStatus.BAD_REQUEST);
        assertThat(result).hasContentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
    }

    @Test
    void getReturnsOrder() {
        Order order = Order.create(UUID.randomUUID(), UUID.randomUUID(), 1);
        when(orderService.get(order.getId())).thenReturn(order);

        var result = mvc.get().uri("/api/orders/{id}", order.getId()).exchange();

        assertThat(result).hasStatus(HttpStatus.OK);
        assertThat(result).bodyJson().extractingPath("$.quantity").isEqualTo(1);
        assertThat(result).bodyJson().doesNotHavePath("$.version");   // không lộ field nội bộ
    }

    @Test
    void getUnknownOrderReturns404ProblemDetail() {
        UUID id = UUID.randomUUID();
        when(orderService.get(id)).thenThrow(new OrderNotFoundException(id));

        var result = mvc.get().uri("/api/orders/{id}", id).exchange();

        assertThat(result).hasStatus(HttpStatus.NOT_FOUND);
        assertThat(result).hasContentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(result).bodyJson().extractingPath("$.orderId").isEqualTo(id.toString());
    }

    @Test
    void getWithInvalidUuidReturns400() {
        assertThat(mvc.get().uri("/api/orders/not-a-uuid")).hasStatus(HttpStatus.BAD_REQUEST);
    }
}
