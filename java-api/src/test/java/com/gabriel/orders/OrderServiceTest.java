package com.gabriel.orders;

import com.gabriel.orders.model.CreateOrderRequest;
import com.gabriel.orders.model.Order;
import com.gabriel.orders.repository.OrderRepository;
import com.gabriel.orders.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OrderServiceTest {

    @Test
    void createCalculatesTotal() {
        OrderService service = new OrderService(new OrderRepository());
        Order order = service.create(new CreateOrderRequest(
                "Ana Souza", "Keyboard", 2, new BigDecimal("49.90")));
        assertEquals(new BigDecimal("99.80"), order.total());
        assertEquals("CREATED", order.status());
        assertNotNull(order.id());
    }

    @Test
    void getByIdThrowsWhenMissing() {
        OrderService service = new OrderService(new OrderRepository());
        assertThrows(ResponseStatusException.class, () -> service.getById(999L));
    }

    @Test
    void totalRevenueSumsAllOrders() {
        OrderService service = new OrderService(new OrderRepository());
        service.create(new CreateOrderRequest("Ana", "Keyboard", 1, new BigDecimal("50.00")));
        service.create(new CreateOrderRequest("Bruno", "Mouse", 2, new BigDecimal("25.00")));
        assertEquals(new BigDecimal("100.00"), service.totalRevenue());
    }
}
