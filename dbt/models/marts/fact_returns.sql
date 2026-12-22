{{ config(materialized='incremental', unique_key='return_id', incremental_strategy='merge') }}
select r.return_id, r.sale_id, r.date_key, s.product_id, s.store_id,
       r.quantity, r.refund_cents, {{ latest_timestamp('r.loaded_at', 's.loaded_at') }} as loaded_at
from {{ ref('stg_returns') }} r
left join {{ ref('stg_sales') }} s on r.sale_id=s.sale_id
{% if is_incremental() %}
where {{ latest_timestamp('r.loaded_at', 's.loaded_at') }} >=
      (select coalesce(max(loaded_at),cast('1900-01-01' as timestamp)) from {{ this }})
{% endif %}
