with candidates as (
 select product_id, product_name, category, loaded_at from {{ ref('stg_sales') }}
 union all
 select product_id, product_name, category, loaded_at from {{ ref('stg_inventory') }}
)
select product_id, product_name, category
from candidates
qualify row_number() over(partition by product_id order by loaded_at desc, product_name, category) = 1
