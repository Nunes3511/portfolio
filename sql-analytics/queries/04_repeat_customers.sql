-- Repeat buyers: total orders and days between first and second order.
WITH first_orders AS (
    SELECT customer_id, MIN(order_date) AS first_order
    FROM orders
    WHERE status = 'completed'
    GROUP BY customer_id
),
second_orders AS (
    SELECT o.customer_id, MIN(o.order_date) AS second_order
    FROM orders o
    JOIN first_orders f ON f.customer_id = o.customer_id
    WHERE o.status = 'completed' AND o.order_date > f.first_order
    GROUP BY o.customer_id
)
SELECT
    c.name,
    (SELECT COUNT(*) FROM orders o2
     WHERE o2.customer_id = c.id AND o2.status = 'completed') AS total_orders,
    f.first_order,
    s.second_order,
    CAST(julianday(s.second_order) - julianday(f.first_order) AS INTEGER) AS days_to_second_order
FROM customers c
JOIN first_orders f ON f.customer_id = c.id
JOIN second_orders s ON s.customer_id = c.id
ORDER BY days_to_second_order;
