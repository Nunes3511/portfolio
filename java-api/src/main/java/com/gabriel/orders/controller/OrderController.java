package com.gabriel.orders.controller;

import com.gabriel.orders.model.CreateOrderRequest;
import com.gabriel.orders.model.Order;
import com.gabriel.orders.service.OrderService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderService service;

    public OrderController(OrderService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<Order> create(@Valid @RequestBody CreateOrderRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(service.create(request));
    }

    @GetMapping("/{id}")
    public Order getById(@PathVariable long id) {
        return service.getById(id);
    }

    @GetMapping
    public List<Order> listAll() {
        return service.listAll();
    }

    @GetMapping("/summary")
    public Map<String, BigDecimal> summary() {
        return Map.of("totalRevenue", service.totalRevenue());
    }
}
