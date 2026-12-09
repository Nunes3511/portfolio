package com.gabriel.orders.model;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotBlank String customer,
        @NotBlank String product,
        @Min(1) int quantity,
        @NotNull BigDecimal unitPrice
) {
}
