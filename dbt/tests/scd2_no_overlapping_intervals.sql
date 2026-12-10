-- Интервалы действия [valid_from, valid_to) версий одного клиента не пересекаются.
select a.customer_id, a.customer_sk as version_a, b.customer_sk as version_b
from {{ source('ods_history', 'customers_scd2') }} as a
join {{ source('ods_history', 'customers_scd2') }} as b
  on a.customer_id = b.customer_id
 and a.customer_sk < b.customer_sk
 and a.valid_from < b.valid_to
 and b.valid_from < a.valid_to
