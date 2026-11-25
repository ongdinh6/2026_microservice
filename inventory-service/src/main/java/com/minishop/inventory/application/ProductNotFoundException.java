package com.minishop.inventory.application;

import java.util.UUID;

public class ProductNotFoundException extends RuntimeException {

    private final UUID productId;

    public ProductNotFoundException(UUID productId) {
        super("Product " + productId + " not found");
        this.productId = productId;
    }

    public UUID getProductId() {
        return productId;
    }
}
