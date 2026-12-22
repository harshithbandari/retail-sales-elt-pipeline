with total_returns as (
 select sale_id, sum(quantity) as returned, sum(refund_cents) as refund
 from {{ ref('fact_returns') }} group by 1
)
select r.sale_id from total_returns r
left join {{ ref('fact_sales') }} s on r.sale_id=s.sale_id
where s.sale_id is null or r.returned > s.quantity or r.refund <> r.returned*s.unit_price_cents
