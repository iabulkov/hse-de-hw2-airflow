{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='order_id',
        on_schema_change='fail',
        indexes=[{'columns': ['order_id'], 'unique': true}]
    )
}}
-- ODS заказов: одна строка на order_id — последнее известное состояние.
-- Инкремент: из STG берётся только пакет var('batch_id'); в ODS попадают только
-- новые и реально изменённые строки (сравнение row_hash). Версия из пакета с более
-- старым updated_at не затирает более свежую (опоздавшие записи, повтор старого пакета).

with batch as (
    select *
    from {{ ref('v_orders_typed') }}
    where batch_id = '{{ var("batch_id") }}'
)

select
    b.order_id,
    b.customer_id,
    b.order_ts,
    b.order_date,
    b.status,
    b.amount,
    b.currency,
    b.is_deleted,
    b.source_updated_at,
    b.row_hash,
    b.batch_id,
    now() as loaded_at
from batch as b
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as t
    where t.order_id = b.order_id
      and (t.row_hash = b.row_hash or t.source_updated_at > b.source_updated_at)
)
{% endif %}
