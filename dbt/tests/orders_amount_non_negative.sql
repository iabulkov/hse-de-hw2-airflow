-- Диапазон: сумма заказа не может быть отрицательной.
select order_id, amount from {{ ref('orders') }} where amount < 0
