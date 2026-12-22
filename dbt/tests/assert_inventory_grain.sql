select date_key, product_id, store_id
from {{ ref('fact_inventory') }}
group by 1, 2, 3
having count(*) > 1 or min(on_hand) < 0
