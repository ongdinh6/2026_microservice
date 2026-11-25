package com.minishop.notification.api;

import com.minishop.notification.application.NotificationService;
import com.minishop.notification.domain.Notification;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** API chỉ đọc: xem các thông báo đã gửi (để kiểm tra/học). */
@RestController
@RequestMapping("/api/notifications")
class NotificationController {

    private final NotificationService notificationService;

    NotificationController(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /** {@code GET /api/notifications?orderId=...} hoặc không tham số = 50 thông báo mới nhất. */
    @GetMapping
    List<NotificationResponse> list(@RequestParam(required = false) UUID orderId) {
        List<Notification> result = orderId == null ? notificationService.latest() : notificationService.findByOrder(orderId);
        return result.stream().map(NotificationResponse::from).toList();
    }

    record NotificationResponse(UUID id, UUID orderId, UUID customerId, Notification.Type type, String message, Instant createdAt) {
        static NotificationResponse from(Notification n) {
            return new NotificationResponse(n.getId(), n.getOrderId(), n.getCustomerId(), n.getType(), n.getMessage(), n.getCreatedAt());
        }
    }
}
