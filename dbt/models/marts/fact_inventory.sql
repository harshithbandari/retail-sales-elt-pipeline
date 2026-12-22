{{ config(materialized='incremental', unique_key='snapshot_id', incremental_strategy='merge') }}
select snapshot_id, date_key, product_id, store_id, on_hand, loaded_at
from {{ ref('stg_inventory') }}
{% if is_incremental() %}
where loaded_at >= (select coalesce(max(loaded_at), cast('1900-01-01' as timestamp)) from {{ this }})
{% endif %}
