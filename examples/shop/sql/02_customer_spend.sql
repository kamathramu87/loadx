SELECT customer_id, SUM(amount) AS spent
FROM paid_orders
GROUP BY customer_id
