-- Чтение результата каждого слоя и проверки повторного запуска.
-- Запуск:  make check   (или: docker compose exec -T dwh psql -U $DWH_USER -d $DWH_DB -f - < sql/read_layers.sql)

\echo '=== STG: строк по пакетам ==='
SELECT 'stg.orders_raw' AS tbl, batch_id, count(*) AS rows FROM stg.orders_raw GROUP BY batch_id
UNION ALL
SELECT 'stg.customers_raw', batch_id, count(*) FROM stg.customers_raw GROUP BY batch_id
ORDER BY 1, 2;

\echo '=== ODS: orders — число строк и уникальность ключа ==='
SELECT count(*)                            AS rows,
       count(DISTINCT order_id)            AS distinct_order_id,
       count(*) - count(DISTINCT order_id) AS duplicate_keys,
       count(*) FILTER (WHERE is_deleted)  AS soft_deleted,
       max(loaded_at)                      AS last_change_at
FROM ods.orders;

\echo '=== ODS: orders — из какого пакета пришла текущая версия строки ==='
SELECT batch_id, count(*) AS rows FROM ods.orders GROUP BY batch_id ORDER BY batch_id;

\echo '=== ODS: customers_scd2 — версии ==='
SELECT customer_id, full_name, city, segment, valid_from, valid_to, is_current,
       opened_by_batch, closed_by_batch
FROM ods.customers_scd2
ORDER BY customer_id, valid_from;

\echo '=== SCD2: больше одной актуальной версии (ожидается 0 строк) ==='
SELECT customer_id, count(*) FROM ods.customers_scd2 WHERE is_current GROUP BY 1 HAVING count(*) > 1;

\echo '=== SCD2: пересечение интервалов (ожидается 0 строк) ==='
SELECT a.customer_id, a.customer_sk, b.customer_sk
FROM ods.customers_scd2 a
JOIN ods.customers_scd2 b
  ON a.customer_id = b.customer_id AND a.customer_sk < b.customer_sk
 AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to;

\echo '=== META: прогресс по пакетам ==='
SELECT * FROM meta.batch_progress ORDER BY batch_date, batch_id;

\echo '=== META: журнал запусков (до/после повтора) ==='
SELECT run_log_id, batch_id, to_char(finished_at, 'HH24:MI:SS') AS finished,
       stg_orders_batch AS stg_ord, stg_customers_batch AS stg_cust,
       ods_orders_total AS ods_rows, ods_orders_distinct AS ods_keys,
       ods_orders_touched AS ods_touched,
       scd2_versions_total AS scd2_ver, scd2_current_total AS scd2_cur,
       scd2_closed, scd2_opened, scd2_action
FROM meta.run_log ORDER BY run_log_id;

\echo '=== META: проверки качества (последние 40) ==='
SELECT batch_id, check_name, violations, status, to_char(checked_at, 'HH24:MI:SS') AS at
FROM meta.dq_results ORDER BY dq_result_id DESC LIMIT 40;
