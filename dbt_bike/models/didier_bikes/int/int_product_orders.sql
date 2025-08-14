with orders as (
    select * from {{ ref('stg_orders') }}
),
order_items as (
    select * from {{ ref('stg_order_items') }}
),
products as (
    select * from {{ ref('stg_products') }}
)
select
    o.order_id,
    o.order_date,
    p.product_id,
    p.product_name,
    oi.quantity,
    oi.list_price,
    oi.discount,
    (oi.quantity * oi.list_price * (1 - oi.discount)) as total_amount
from products p 
left join order_items oi on oi.product_id=p.product_id
left join orders o on o.order_id=oi.order_id
where oi.product_id is not null
