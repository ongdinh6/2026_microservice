package com.minishop.payment.api;

import com.minishop.payment.application.PaymentService;
import com.minishop.payment.domain.Payment;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** API chỉ đọc. Thu/hoàn tiền chỉ xảy ra qua event. */
@RestController
@RequestMapping("/api/payments")
class PaymentController {

    private final PaymentService paymentService;

    PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @GetMapping
    List<PaymentResponse> list() {
        return paymentService.findAll().stream().map(PaymentResponse::from).toList();
    }

    @GetMapping("/{orderId}")
    PaymentResponse get(@PathVariable UUID orderId) {
        return paymentService.find(orderId).map(PaymentResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No payment for order " + orderId));
    }

    record PaymentResponse(UUID orderId, BigDecimal amount, Payment.Status status, Instant createdAt, Instant updatedAt) {
        static PaymentResponse from(Payment p) {
            return new PaymentResponse(p.getOrderId(), p.getAmount(), p.getStatus(), p.getCreatedAt(), p.getUpdatedAt());
        }
    }
}
