with latest as (
 select payload, loaded_at
 from {{ source('retail_raw', 'sales') }}
 qualify row_number() over (
   partition by {{ payload_field('sale_id') }}::varchar order by loaded_at desc, source_filename desc, source_row desc
 ) = 1
)
select {{ payload_field('sale_id') }}::varchar as sale_id,
       {{ payload_field('date') }}::date as date_key,
       {{ payload_field('product_id') }}::varchar as product_id,
       {{ payload_field('product_name') }}::varchar as product_name,
       {{ payload_field('category') }}::varchar as category,
       {{ payload_field('store_id') }}::varchar as store_id,
       {{ payload_field('city') }}::varchar as city,
       {{ payload_field('quantity') }}::integer as quantity,
       {{ payload_field('unit_price_cents') }}::integer as unit_price_cents,
       loaded_at
from latest
