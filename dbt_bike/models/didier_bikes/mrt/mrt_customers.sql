with customer_orders as (
    select * from {{ ref('int_customer_orders') }}
)
select
    customer_id,
    customer_name,
    count(distinct order_id) as total_orders,
    sum(total_amount) as total_revenue,
    avg(total_amount) as avg_order_value
from customer_orders
group by customer_id,customer_name
