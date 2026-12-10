-- У клиента не более одной актуальной версии.
select customer_id, count(*) as current_versions
from {{ source('ods_history', 'customers_scd2') }}
where is_current
group by customer_id
having count(*) > 1
