package com.minishop.notification.domain;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationTest {

    @Test
    void confirmedMessageMentionsOrder() {
        UUID orderId = UUID.randomUUID();
        Notification n = Notification.orderConfirmed(orderId, UUID.randomUUID());

        assertThat(n.getType()).isEqualTo(Notification.Type.ORDER_CONFIRMED);
        assertThat(n.getMessage()).contains(orderId.toString()).contains("xác nhận");
    }

    @Test
    void cancelledMessageTranslatesKnownReasons() {
        assertThat(Notification.orderCancelled(UUID.randomUUID(), UUID.randomUUID(), "OUT_OF_STOCK").getMessage())
                .contains("hết hàng");
        assertThat(Notification.orderCancelled(UUID.randomUUID(), UUID.randomUUID(), "PRODUCT_NOT_FOUND").getMessage())
                .contains("không tồn tại");
    }

    /** Producer thêm lý do mới mà service này chưa biết → vẫn hiển thị, không lỗi (tolerant reader). */
    @Test
    void unknownReasonIsShownAsIs() {
        assertThat(Notification.describe("PAYMENT_FAILED")).isEqualTo("PAYMENT_FAILED");
        assertThat(Notification.describe(null)).isEqualTo("không xác định");
    }
}
