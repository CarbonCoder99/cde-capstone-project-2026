-- line total must equal quantity * unit_price (to the cent). Returns offending rows.

select order_item_id, quantity, unit_price, line_total
from {{ ref('stg_postgres_order_items') }}
where abs(line_total - quantity * unit_price) > 0.01