SELECT 
    order_id,
    customer_id,
    order_status,
    order_date,
    required_date,
    SAFE.PARSE_DATE('%Y-%m-%d', shipped_date) as shipped_date
FROM {{source("Didier_Bikes","orders")}}