package com.minishop.inventory.api;

import com.minishop.inventory.application.InventoryService;
import com.minishop.inventory.domain.Product;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/** API chỉ đọc: xem sản phẩm & tồn kho. Việc trừ kho chỉ xảy ra qua event (OrderCreated), không qua REST. */
@RestController
@RequestMapping("/api/products")
class ProductController {

    private final InventoryService inventoryService;

    ProductController(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @GetMapping
    List<ProductResponse> list() {
        return inventoryService.findAll().stream().map(ProductResponse::from).toList();
    }

    @GetMapping("/{id}")
    ProductResponse get(@PathVariable UUID id) {
        return ProductResponse.from(inventoryService.get(id));
    }

    record ProductResponse(UUID id, String name, int availableQuantity, BigDecimal price) {
        static ProductResponse from(Product p) {
            return new ProductResponse(p.getId(), p.getName(), p.getAvailableQuantity(), p.getPrice());
        }
    }
}
