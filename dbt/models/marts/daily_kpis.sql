{{ config(materialized='view') }}
with s as (
 select date_key, count(*) as sales_lines, sum(gross_cents) as gross_cents
 from {{ ref('fact_sales') }} group by 1
), r as (
 select date_key, count(*) as return_lines, sum(refund_cents) as refund_cents
 from {{ ref('fact_returns') }} group by 1
), i as (
 select date_key, sum(on_hand) as day_end_on_hand
 from {{ ref('fact_inventory') }} group by 1
)
select d.date_key, coalesce(s.sales_lines,0) as sales_lines, coalesce(r.return_lines,0) as return_lines,
       coalesce(s.gross_cents,0) as gross_cents, coalesce(r.refund_cents,0) as refund_cents,
       coalesce(s.gross_cents,0)-coalesce(r.refund_cents,0) as net_cents, i.day_end_on_hand
from {{ ref('dim_date') }} d
left join s on d.date_key=s.date_key
left join r on d.date_key=r.date_key
left join i on d.date_key=i.date_key
