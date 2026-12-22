with dates as (
 select date_key from {{ ref('stg_sales') }}
 union
 select date_key from {{ ref('stg_returns') }}
 union
 select date_key from {{ ref('stg_inventory') }}
)
select date_key, year(date_key) as year, month(date_key) as month, day(date_key) as day
from dates
