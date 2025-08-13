with product_sales as (
    select * from {{ ref('int_product_orders') }}
)
select
    product_id,
    product_name,
    count(distinct order_id) as total_orders,
    sum(quantity) as total_quantity_sold,
    sum(total_amount) as total_revenue,
    avg(list_price) as avg_price
from product_sales
group by product_id,product_name
