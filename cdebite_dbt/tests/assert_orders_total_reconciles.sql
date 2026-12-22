-- total_amount must equal subtotal + delivery fee - discount (to the cent). Returns offending rows.
select
    order_id,
    total_amount,
    subtotal_amount + delivery_fee - discount_amount as expected_total
from {{ ref('stg_postgres_orders') }}
where abs(total_amount - (subtotal_amount + delivery_fee - discount_amount)) > 0.01