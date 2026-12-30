SELECT customer_id, amount
FROM loadx_demo.raw_orders
WHERE status = 'paid' AND order_date <= :run_date
