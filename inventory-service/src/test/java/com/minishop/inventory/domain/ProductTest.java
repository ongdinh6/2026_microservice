package com.minishop.inventory.domain;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductTest {

    @Test
    void reserveDecreasesStockWhenEnough() {
        Product p = Product.create("Keyboard", 5);

        assertThat(p.reserve(3)).isTrue();
        assertThat(p.getAvailableQuantity()).isEqualTo(2);
    }

    @Test
    void reserveExactlyAllStock() {
        Product p = Product.create("Keyboard", 2);

        assertThat(p.reserve(2)).isTrue();
        assertThat(p.getAvailableQuantity()).isZero();
    }

    @Test
    void reserveFailsWithoutChangingStockWhenNotEnough() {
        Product p = Product.create("Keyboard", 2);

        assertThat(p.reserve(3)).isFalse();
        assertThat(p.getAvailableQuantity()).isEqualTo(2);
    }

    @Test
    void rejectsInvalidQuantities() {
        assertThatThrownBy(() -> Product.create("Keyboard", 1).reserve(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Product.create("Keyboard", -1)).isInstanceOf(IllegalArgumentException.class);
    }
}
