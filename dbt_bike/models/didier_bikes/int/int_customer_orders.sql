with orders as (
    select * from {{ ref('stg_orders') }}
),
order_items as (
    select * from {{ ref('stg_order_items') }}
),
customers as (
    select 
        *
    from {{ ref('stg_customers') }}
)
select
    o.order_id,
    o.order_date,
    c.customer_id,
    c.first_name || ' ' || c.last_name as customer_name,
    oi.quantity,
    oi.list_price,
    oi.discount,
    (oi.quantity * oi.list_price * (1 - oi.discount)) as total_amount
from customers c 
left join orders o on o.customer_id=c.customer_id
left join order_items oi on oi.order_id=o.order_id
