"""Шаги пайплайна. Каждая функция выполняется в одной транзакции и идемпотентна."""
import csv
import logging

from . import config

log = logging.getLogger(__name__)

RAW_TABLES = {
    "orders": ("stg.orders_raw", config.ORDERS_COLUMNS),
    "customers": ("stg.customers_raw", config.CUSTOMERS_COLUMNS),
}


def _read_sql(name: str) -> str:
    return (config.SQL_DIR / name).read_text(encoding="utf-8")


def check_batch_files(batch_id: str) -> dict:
    """Проверяет, что пакет существует и заголовки файлов соответствуют контракту."""
    config.parse_batch_id(batch_id)
    result = {}
    for entity, (_, columns) in RAW_TABLES.items():
        path = config.batch_dir(batch_id) / f"{entity}.csv"
        if not path.is_file():
            raise FileNotFoundError(f"Нет файла пакета: {path}")
        with path.open(encoding="utf-8", newline="") as f:
            header = next(csv.reader(f), None)
        if header != columns:
            raise ValueError(f"{path}: заголовок {header} не совпадает с контрактом {columns}")
        result[entity] = str(path)
    return result


def create_schemas(conn) -> str:
    """Создаёт схемы и таблицы; возвращает время БД — точку отсчёта запуска."""
    with conn.cursor() as cur:
        cur.execute(_read_sql("ddl.sql"))
        cur.execute("SELECT clock_timestamp()::text")
        started_at = cur.fetchone()[0]
    conn.commit()
    return started_at


def load_raw(conn, entity: str, batch_id: str) -> int:
    """Источник -> STG. Пакет заменяется целиком по batch_id (delete + copy в одной транзакции)."""
    table, columns = RAW_TABLES[entity]
    path = config.batch_dir(batch_id) / f"{entity}.csv"
    col_list = ", ".join(columns)
    tmp = f"tmp_{entity}_raw"
    with conn.cursor() as cur:
        cur.execute(f"CREATE TEMP TABLE {tmp} ({', '.join(c + ' text' for c in columns)}) ON COMMIT DROP")
        with path.open(encoding="utf-8", newline="") as f:
            cur.copy_expert(f"COPY {tmp} ({col_list}) FROM STDIN WITH (FORMAT csv, HEADER true)", f)
        cur.execute(f"DELETE FROM {table} WHERE batch_id = %s", (batch_id,))
        deleted = cur.rowcount
        cur.execute(
            f"INSERT INTO {table} ({col_list}, batch_id, source_file) "
            f"SELECT {col_list}, %s, %s FROM {tmp}",
            (batch_id, f"{batch_id}/{entity}.csv"),
        )
        inserted = cur.rowcount
    conn.commit()
    log.info("%s: batch_id=%s, удалено прежних строк=%s, загружено=%s", table, batch_id, deleted, inserted)
    return inserted


def apply_customers_scd2(conn, batch_id: str) -> dict:
    """STG -> ODS для клиентов с историей SCD2.

    Пакет старше уже применённого не применяется: иначе история «поехала бы назад».
    """
    batch_date = config.parse_batch_id(batch_id)
    with conn.cursor() as cur:
        cur.execute("SELECT max(valid_from) FROM ods.customers_scd2")
        watermark = cur.fetchone()[0]
        if watermark is not None and batch_date < watermark:
            conn.rollback()
            log.warning(
                "SCD2 пропущен: дата пакета %s меньше границы истории %s (повтор старого пакета)",
                batch_date, watermark,
            )
            return {"action": "skipped_out_of_order", "closed": 0, "opened": 0}

        params = {"batch_id": batch_id, "batch_date": batch_date}
        cur.execute(_read_sql("scd2_close.sql"), params)
        closed = cur.rowcount
        cur.execute(_read_sql("scd2_open.sql"), params)
        opened = cur.rowcount
    conn.commit()
    log.info("SCD2: batch_id=%s, закрыто версий=%s, открыто версий=%s", batch_id, closed, opened)
    return {"action": "applied", "closed": closed, "opened": opened}


def log_run(conn, batch_id: str, airflow_run_id: str, scd2: dict, started_at) -> dict:
    """Фиксирует прогресс пакета и показатели слоёв после запуска."""
    batch_date = config.parse_batch_id(batch_id)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO meta.batch_progress (batch_id, batch_date, status)
            VALUES (%s, %s, 'success')
            ON CONFLICT (batch_id) DO UPDATE
               SET status = 'success',
                   run_count = meta.batch_progress.run_count + 1,
                   last_loaded_at = now()
            """,
            (batch_id, batch_date),
        )
        cur.execute(
            """
            INSERT INTO meta.run_log (
                airflow_run_id, batch_id,
                stg_orders_batch, stg_customers_batch, stg_orders_total,
                ods_orders_total, ods_orders_distinct, ods_orders_touched,
                scd2_versions_total, scd2_current_total,
                scd2_closed, scd2_opened, scd2_action)
            SELECT %(run_id)s, %(batch_id)s,
                   (SELECT count(*) FROM stg.orders_raw    WHERE batch_id = %(batch_id)s),
                   (SELECT count(*) FROM stg.customers_raw WHERE batch_id = %(batch_id)s),
                   (SELECT count(*) FROM stg.orders_raw),
                   (SELECT count(*) FROM ods.orders),
                   (SELECT count(DISTINCT order_id) FROM ods.orders),
                   (SELECT count(*) FROM ods.orders WHERE loaded_at >= %(started_at)s),
                   (SELECT count(*) FROM ods.customers_scd2),
                   (SELECT count(*) FROM ods.customers_scd2 WHERE is_current),
                   %(closed)s, %(opened)s, %(action)s
            RETURNING ods_orders_total, ods_orders_distinct, ods_orders_touched,
                      scd2_versions_total, scd2_current_total
            """,
            {
                "run_id": airflow_run_id, "batch_id": batch_id, "started_at": started_at,
                "closed": scd2["closed"], "opened": scd2["opened"], "action": scd2["action"],
            },
        )
        row = cur.fetchone()
    conn.commit()
    summary = dict(zip(
        ["ods_orders_total", "ods_orders_distinct", "ods_orders_touched",
         "scd2_versions_total", "scd2_current_total"], row))
    log.info("Итог запуска batch_id=%s: %s, scd2=%s", batch_id, summary, scd2)
    return summary
