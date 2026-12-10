-- Типизация и очистка клиентов. row_hash считается по атрибутам, историю которых ведёт SCD2.
with typed as (
    select
        case when customer_id ~ '^\d+$' then customer_id::bigint end as customer_id,
        btrim(full_name)                 as full_name,
        nullif(btrim(city), '')          as city,
        lower(nullif(btrim(segment), '')) as segment,
        batch_id
    from {{ source('stg', 'customers_raw') }}
)

select
    *,
    md5(concat_ws('|', full_name, coalesce(city, ''), coalesce(segment, ''))) as row_hash
from typed
