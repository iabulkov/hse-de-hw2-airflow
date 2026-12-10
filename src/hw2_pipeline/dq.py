"""Критические проверки качества пакета в STG — до любых изменений в ODS.

Каждая проверка — SQL, возвращающий число нарушений. Результаты пишутся в meta.dq_results
и фиксируются (commit) до выброса исключения, чтобы провал был виден и в таблице, и в статусе задачи.
"""
import logging

from . import config

log = logging.getLogger(__name__)

_INT = r"'^\d+$'"
_NUM = r"'^-?\d+(\.\d+)?$'"
_TS = r"'^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}$'"
_STATUSES = ", ".join(f"'{s}'" for s in config.ALLOWED_STATUSES)

O = "stg.orders_raw WHERE batch_id = %(batch_id)s"
C = "stg.customers_raw WHERE batch_id = %(batch_id)s"

CHECKS = [
    ("orders.batch_not_empty",
     f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {O}"),
    ("customers.batch_not_empty",
     f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {C}"),
    ("orders.order_id.not_null_integer",
     f"SELECT count(*) FROM {O} AND (order_id IS NULL OR order_id !~ {_INT})"),
    ("orders.order_id.unique_in_batch",
     f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n FROM {O} "
     f"AND order_id IS NOT NULL GROUP BY order_id HAVING count(*) > 1) d"),
    ("orders.customer_id.not_null_integer",
     f"SELECT count(*) FROM {O} AND (customer_id IS NULL OR customer_id !~ {_INT})"),
    ("orders.amount.numeric_non_negative",
     f"SELECT count(*) FROM {O} AND (amount IS NULL OR amount !~ {_NUM} OR amount LIKE '-%%')"),
    ("orders.status.accepted_values",
     f"SELECT count(*) FROM {O} AND (status IS NULL OR status NOT IN ({_STATUSES}))"),
    ("orders.timestamps.format",
     f"SELECT count(*) FROM {O} AND (order_ts IS NULL OR order_ts !~ {_TS} "
     f"OR updated_at IS NULL OR updated_at !~ {_TS})"),
    ("orders.is_deleted.boolean",
     f"SELECT count(*) FROM {O} AND (is_deleted IS NULL OR is_deleted NOT IN ('0', '1'))"),
    ("customers.customer_id.not_null_integer",
     f"SELECT count(*) FROM {C} AND (customer_id IS NULL OR customer_id !~ {_INT})"),
    ("customers.customer_id.unique_in_batch",
     f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n FROM {C} "
     f"AND customer_id IS NOT NULL GROUP BY customer_id HAVING count(*) > 1) d"),
    ("customers.full_name.not_null",
     f"SELECT count(*) FROM {C} AND (full_name IS NULL OR btrim(full_name) = '')"),
    # Ссылка на справочник: клиент заказа есть в срезе пакета либо в истории ODS.
    ("orders.customer_id.exists_in_customers",
     "SELECT count(*) FROM stg.orders_raw o WHERE o.batch_id = %(batch_id)s "
     "AND o.customer_id IS NOT NULL "
     "AND NOT EXISTS (SELECT 1 FROM stg.customers_raw c "
     "                WHERE c.batch_id = %(batch_id)s AND c.customer_id = o.customer_id) "
     "AND NOT EXISTS (SELECT 1 FROM ods.customers_scd2 h "
     "                WHERE h.customer_id::text = o.customer_id)"),
]


class DataQualityError(Exception):
    pass


def run_stg_checks(conn, batch_id: str, airflow_run_id: str = None) -> list:
    """Выполняет все проверки; при нарушениях — DataQualityError (после записи результатов)."""
    results = []
    with conn.cursor() as cur:
        for name, sql in CHECKS:
            cur.execute(sql, {"batch_id": batch_id})
            violations = int(cur.fetchone()[0])
            status = "passed" if violations == 0 else "failed"
            results.append({"check": name, "violations": violations, "status": status})
            cur.execute(
                "INSERT INTO meta.dq_results (airflow_run_id, batch_id, check_name, violations, status) "
                "VALUES (%s, %s, %s, %s, %s)",
                (airflow_run_id, batch_id, name, violations, status),
            )
            log.info("DQ %-45s violations=%-4s %s", name, violations, status.upper())
    conn.commit()

    failed = [r for r in results if r["status"] == "failed"]
    if failed:
        details = "; ".join(f"{r['check']}={r['violations']}" for r in failed)
        raise DataQualityError(
            f"Пакет {batch_id} не прошёл проверки качества ({len(failed)} из {len(results)}): {details}. "
            f"ODS не изменён."
        )
    return results
