-- SCD2 для ods.customers_scd2. Источник — полный срез клиентов одного пакета.
-- Параметры: %(batch_id)s, %(batch_date)s. Шаги scd2_close.sql и scd2_open.sql выполняются в одной транзакции.
-- Изменения определяются сравнением бизнес-ключа и row_hash, поэтому повтор
-- того же пакета не закрывает и не открывает ни одной версии.


-- Шаг 1. Закрываем актуальные версии, которые изменились либо исчезли из среза (удаление).
UPDATE ods.customers_scd2 AS t
SET valid_to        = %(batch_date)s,
    is_current      = false,
    closed_by_batch = %(batch_id)s
WHERE t.is_current
  AND NOT EXISTS (
        SELECT 1
        FROM stg.v_customers_typed AS s
        WHERE s.batch_id    = %(batch_id)s
          AND s.customer_id = t.customer_id
          AND s.row_hash    = t.row_hash
  );
