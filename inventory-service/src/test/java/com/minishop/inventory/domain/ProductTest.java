package com.minishop.inventory.domain;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProductTest {

    private static final BigDecimal PRICE = new BigDecimal("100.00");

    @Test
    void reserveDecreasesStockWhenEnough() {
        Product p = Product.create("Keyboard", 5, PRICE);

        assertThat(p.reserve(3)).isTrue();
        assertThat(p.getAvailableQuantity()).isEqualTo(2);
    }

    @Test
    void reserveExactlyAllStock() {
        Product p = Product.create("Keyboard", 2, PRICE);

        assertThat(p.reserve(2)).isTrue();
        assertThat(p.getAvailableQuantity()).isZero();
    }

    @Test
    void reserveFailsWithoutChangingStockWhenNotEnough() {
        Product p = Product.create("Keyboard", 2, PRICE);

        assertThat(p.reserve(3)).isFalse();
        assertThat(p.getAvailableQuantity()).isEqualTo(2);
    }

    @Test
    void releaseReturnsStock() {
        Product p = Product.create("Keyboard", 5, PRICE);
        p.reserve(3);

        p.release(3);

        assertThat(p.getAvailableQuantity()).isEqualTo(5);
    }

    @Test
    void priceIsUnitPriceTimesQuantity() {
        assertThat(Product.create("Keyboard", 5, PRICE).priceOf(3)).isEqualByComparingTo("300");
    }

    @Test
    void rejectsInvalidQuantities() {
        assertThatThrownBy(() -> Product.create("Keyboard", 1, PRICE).reserve(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Product.create("Keyboard", -1, PRICE)).isInstanceOf(IllegalArgumentException.class);
    }
}
