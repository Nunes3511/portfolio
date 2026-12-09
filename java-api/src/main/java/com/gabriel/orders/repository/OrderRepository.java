package com.gabriel.orders.repository;

import com.gabriel.orders.model.Order;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Repository
public class OrderRepository {
    private final Map<Long, Order> store = new ConcurrentHashMap<>();
    private final AtomicLong sequence = new AtomicLong(1);

    public Order save(Order order) {
        long id = order.id() == null ? sequence.getAndIncrement() : order.id();
        Order saved = new Order(id, order.customer(), order.product(), order.quantity(),
                order.unitPrice(), order.total(), order.status(), order.createdAt());
        store.put(id, saved);
        return saved;
    }

    public Optional<Order> findById(long id) {
        return Optional.ofNullable(store.get(id));
    }

    public List<Order> findAll() {
        return List.copyOf(store.values());
    }
}
