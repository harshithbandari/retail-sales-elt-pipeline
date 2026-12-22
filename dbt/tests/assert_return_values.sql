select r.return_id
from {{ ref('fact_returns') }} r join {{ ref('fact_sales') }} s on r.sale_id=s.sale_id
where r.quantity <= 0 or r.refund_cents < 0 or r.refund_cents <> r.quantity*s.unit_price_cents
   or r.date_key < s.date_key
