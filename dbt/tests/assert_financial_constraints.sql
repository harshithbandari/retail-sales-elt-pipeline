select sale_id from {{ ref('fact_sales') }}
where quantity <= 0 or unit_price_cents < 0 or gross_cents <> quantity * unit_price_cents
