with latest as (
 select payload, loaded_at
 from {{ source('retail_raw', 'returns') }}
 qualify row_number() over (
   partition by {{ payload_field('return_id') }}::varchar order by loaded_at desc, source_filename desc, source_row desc
 ) = 1
)
select {{ payload_field('return_id') }}::varchar as return_id,
       {{ payload_field('sale_id') }}::varchar as sale_id,
       {{ payload_field('date') }}::date as date_key,
       {{ payload_field('quantity') }}::integer as quantity,
       {{ payload_field('refund_cents') }}::integer as refund_cents,
       loaded_at
from latest
