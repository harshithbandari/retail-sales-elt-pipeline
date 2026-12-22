with latest as (
 select payload, loaded_at
 from {{ source('retail_raw', 'inventory') }}
 qualify row_number() over (
   partition by {{ payload_field('snapshot_id') }}::varchar order by loaded_at desc, source_filename desc, source_row desc
 ) = 1
)
select {{ payload_field('snapshot_id') }}::varchar as snapshot_id,
       {{ payload_field('date') }}::date as date_key,
       {{ payload_field('product_id') }}::varchar as product_id,
       {{ payload_field('product_name') }}::varchar as product_name,
       {{ payload_field('category') }}::varchar as category,
       {{ payload_field('store_id') }}::varchar as store_id,
       {{ payload_field('city') }}::varchar as city,
       {{ payload_field('on_hand') }}::integer as on_hand,
       loaded_at
from latest
