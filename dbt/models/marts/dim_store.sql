with candidates as (
 select store_id, city, loaded_at from {{ ref('stg_sales') }}
 union all
 select store_id, city, loaded_at from {{ ref('stg_inventory') }}
)
select store_id, city
from candidates
qualify row_number() over(partition by store_id order by loaded_at desc, city) = 1
