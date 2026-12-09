-- Top 5 customers by lifetime value, with average ticket.
WITH order_totals AS (
    SELECT
        o.id,
        o.customer_id,
        SUM(oi.quantity * oi.unit_price) AS total
    FROM orders o
    JOIN order_items oi ON oi.order_id = o.id
    WHERE o.status = 'completed'
    GROUP BY o.id
)
SELECT
    c.name,
    c.region,
    COUNT(ot.id) AS orders,
    ROUND(SUM(ot.total), 2) AS lifetime_value,
    ROUND(AVG(ot.total), 2) AS avg_ticket
FROM customers c
JOIN order_totals ot ON ot.customer_id = c.id
GROUP BY c.id
ORDER BY lifetime_value DESC
LIMIT 5;
