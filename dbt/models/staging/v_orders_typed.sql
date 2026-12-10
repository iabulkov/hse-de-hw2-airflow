-- Типизация и очистка заказов. Приведение типов безопасное: строка с мусором даёт NULL,
-- а не ошибку запроса (сами нарушения ловит задача dq_check_stg до запуска dbt).
with src as (
    select * from {{ source('stg', 'orders_raw') }}
),

typed as (
    select
        case when order_id    ~ '^\d+$' then order_id::bigint    end as order_id,
        case when customer_id ~ '^\d+$' then customer_id::bigint end as customer_id,
        case when order_ts   ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$' then order_ts::timestamp   end as order_ts,
        lower(btrim(status))                                         as status,
        case when amount ~ '^-?\d+(\.\d+)?$' then amount::numeric(12, 2) end as amount,
        upper(btrim(currency))                                       as currency,
        case when updated_at ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$' then updated_at::timestamp end as source_updated_at,
        (is_deleted = '1')                                           as is_deleted,
        batch_id
    from src
)

select
    *,
    order_ts::date as order_date,
    md5(concat_ws('|', customer_id, order_ts, status, amount, currency, source_updated_at, is_deleted)) as row_hash
from typed
