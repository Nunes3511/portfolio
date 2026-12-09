package com.gabriel.orders.model;

import java.math.BigDecimal;
import java.time.Instant;

public record Order(
        Long id,
        String customer,
        String product,
        int quantity,
        BigDecimal unitPrice,
        BigDecimal total,
        String status,
        Instant createdAt
) {
}
