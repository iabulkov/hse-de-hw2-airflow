-- SCD2, шаг 2 (см. scd2_close.sql). Параметры: %(batch_id)s, %(batch_date)s.
-- Открываем версии для клиентов без актуальной версии:
-- новые, изменённые (только что закрытые) и вернувшиеся после удаления.
INSERT INTO ods.customers_scd2
    (customer_id, full_name, city, segment, row_hash, valid_from, opened_by_batch)
SELECT s.customer_id, s.full_name, s.city, s.segment, s.row_hash,
       %(batch_date)s, %(batch_id)s
FROM stg.v_customers_typed AS s
WHERE s.batch_id = %(batch_id)s
  AND NOT EXISTS (
        SELECT 1
        FROM ods.customers_scd2 AS t
        WHERE t.customer_id = s.customer_id
          AND t.is_current
  );
