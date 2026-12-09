package com.gabriel.orders.service;

import com.gabriel.orders.model.CreateOrderRequest;
import com.gabriel.orders.model.Order;
import com.gabriel.orders.repository.OrderRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

@Service
public class OrderService {
    private final OrderRepository repository;

    public OrderService(OrderRepository repository) {
        this.repository = repository;
    }

    public Order create(CreateOrderRequest request) {
        BigDecimal total = request.unitPrice().multiply(BigDecimal.valueOf(request.quantity()));
        Order order = new Order(null, request.customer(), request.product(),
                request.quantity(), request.unitPrice(), total, "CREATED", Instant.now());
        return repository.save(order);
    }

    public Order getById(long id) {
        return repository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found: " + id));
    }

    public List<Order> listAll() {
        return repository.findAll();
    }

    public BigDecimal totalRevenue() {
        return repository.findAll().stream()
                .map(Order::total)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}
