{{ config(materialized='view') }}
-- Актуальное состояние клиентов поверх истории SCD2.
select customer_id, full_name, city, segment, valid_from
from {{ source('ods_history', 'customers_scd2') }}
where is_current
