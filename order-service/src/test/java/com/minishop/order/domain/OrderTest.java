package com.minishop.order.domain;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit test thuần Java cho state machine — không Spring, không DB → chạy trong vài ms. */
class OrderTest {

    private static final UUID CUSTOMER = UUID.randomUUID();
    private static final UUID PRODUCT = UUID.randomUUID();

    @Test
    void newOrderIsPendingWithGeneratedId() {
        Order order = Order.create(CUSTOMER, PRODUCT, 2);

        assertThat(order.getId()).isNotNull();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(order.getQuantity()).isEqualTo(2);
        assertThat(order.getVersion()).as("version null = entity mới chưa lưu").isNull();
        assertThat(order.getCreatedAt()).isEqualTo(order.getUpdatedAt());
    }

    /** Postgres chỉ lưu micro giây → timestamp không được có phần lẻ dưới micro giây. */
    @Test
    void timestampsAreTruncatedToMicros() {
        Order order = Order.create(CUSTOMER, PRODUCT, 1);

        assertThat(order.getCreatedAt().getNano() % 1_000).isZero();
    }

    @Test
    void rejectsNonPositiveQuantity() {
        assertThatThrownBy(() -> Order.create(CUSTOMER, PRODUCT, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quantity");
    }

    @Test
    void rejectsMissingIds() {
        assertThatThrownBy(() -> Order.create(null, PRODUCT, 1)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> Order.create(CUSTOMER, null, 1)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void pendingOrderCanBeConfirmed() {
        Order order = Order.create(CUSTOMER, PRODUCT, 1);

        assertThat(order.confirm()).isTrue();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void pendingOrderCanBeCancelledWithReason() {
        Order order = Order.create(CUSTOMER, PRODUCT, 1);

        assertThat(order.cancel("OUT_OF_STOCK")).isTrue();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.getCancelReason()).isEqualTo("OUT_OF_STOCK");
    }

    /** Mô phỏng event đến TRÙNG (Phase 2+): confirm lần 2 phải bị bỏ qua an toàn, không ném exception. */
    @Test
    void confirmTwiceIsIgnored() {
        Order order = Order.create(CUSTOMER, PRODUCT, 1);
        order.confirm();

        assertThat(order.confirm()).isFalse();
        assertThat(order.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
    }

    /** Mô phỏng event đến SAI THỨ TỰ/mâu thuẫn: đơn đã CONFIRMED thì không thể bị CANCELLED. */
    @Test
    void terminalStatesCannotChange() {
        Order confirmed = Order.create(CUSTOMER, PRODUCT, 1);
        confirmed.confirm();
        assertThat(confirmed.cancel("late")).isFalse();
        assertThat(confirmed.getStatus()).isEqualTo(OrderStatus.CONFIRMED);

        Order cancelled = Order.create(CUSTOMER, PRODUCT, 1);
        cancelled.cancel("OUT_OF_STOCK");
        assertThat(cancelled.confirm()).isFalse();
        assertThat(cancelled.getStatus()).isEqualTo(OrderStatus.CANCELLED);
    }
}
