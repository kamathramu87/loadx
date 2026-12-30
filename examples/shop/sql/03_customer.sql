SELECT
  c.customer_id, c.name, c.city,
  IF(s.spent >= 1000, 'gold', 'standard') AS tier,
  :run_date AS snapshot_date
FROM loadx_demo.raw_customers c
LEFT JOIN customer_spend s ON s.customer_id = c.customer_id
WHERE c.export_date = :run_date
