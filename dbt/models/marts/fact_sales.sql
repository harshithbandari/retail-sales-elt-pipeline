{{ config(materialized='incremental', unique_key='sale_id', incremental_strategy='merge') }}
select sale_id, date_key, product_id, store_id, quantity, unit_price_cents,
       quantity * unit_price_cents as gross_cents, loaded_at
from {{ ref('stg_sales') }}
{% if is_incremental() %}
where loaded_at >= (select coalesce(max(loaded_at), cast('1900-01-01' as timestamp)) from {{ this }})
{% endif %}
