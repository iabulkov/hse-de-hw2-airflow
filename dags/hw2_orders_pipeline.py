"""ДЗ2: источник (CSV-пакеты) -> STG -> ODS под управлением Airflow.

Запуск вручную с параметром batch_id (имя каталога в sample_data/batches):
    airflow dags trigger hw2_orders_pipeline --conf '{"batch_id": "2026-11-01"}'

Граф:
    resolve_batch -> create_schemas -> [load_orders_to_stg, load_customers_to_stg]
        -> dq_check_stg -> dbt_run -> apply_customers_scd2 -> dbt_test -> log_run
"""
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from hw2_pipeline import dq, steps

DWH_CONN_ID = "dwh_postgres"
DBT_DIR = "/opt/airflow/dbt"
# dbt установлен в отдельное окружение, чтобы его зависимости не конфликтовали с Airflow.
BATCH_ID = "{{ ti.xcom_pull(task_ids='resolve_batch') }}"


def dbt_cmd(verb: str) -> str:
    return (
        f"cd {DBT_DIR} && /opt/dbt_venv/bin/dbt {verb} --profiles-dir {DBT_DIR} "
        "--target-path /tmp/dbt_target --log-path /tmp/dbt_logs "
        "--vars '{\"batch_id\": \"" + BATCH_ID + "\"}'"
    )


def _conn():
    return PostgresHook(postgres_conn_id=DWH_CONN_ID).get_conn()


@dag(
    dag_id="hw2_orders_pipeline",
    description="CSV-пакеты -> STG -> ODS: инкремент заказов (dbt), SCD2 клиентов, проверки качества",
    start_date=datetime(2026, 11, 1),
    schedule=None,                 # пакеты запускаются вручную с явным batch_id
    catchup=False,
    max_active_runs=1,             # пакеты применяются строго по одному
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    params={
        "batch_id": Param(
            "2026-11-01",
            type="string",
            pattern=r"^\d{4}-\d{2}-\d{2}(_[a-z0-9]+)?$",
            description="Каталог пакета в sample_data/batches, например 2026-11-01",
        )
    },
    tags=["hw2", "stg", "ods", "dbt", "scd2"],
)
def hw2_orders_pipeline():

    @task(retries=0)
    def resolve_batch() -> str:
        """Фиксирует вход запуска: проверяет batch_id и наличие файлов пакета."""
        batch_id = get_current_context()["params"]["batch_id"]
        try:
            files = steps.check_batch_files(batch_id)
        except (ValueError, FileNotFoundError) as exc:
            raise AirflowFailException(str(exc)) from exc
        print(f"batch_id={batch_id}, файлы: {files}")
        return batch_id

    @task
    def create_schemas() -> str:
        """Идемпотентный DDL. Возвращает время БД на начало запуска."""
        conn = _conn()
        try:
            return steps.create_schemas(conn)
        finally:
            conn.close()

    @task
    def load_to_stg(entity: str, batch_id: str) -> int:
        """Источник -> STG: пакет заменяется целиком по batch_id."""
        conn = _conn()
        try:
            return steps.load_raw(conn, entity, batch_id)
        finally:
            conn.close()

    @task(retries=0)
    def dq_check_stg(batch_id: str) -> int:
        """Критические проверки пакета. При нарушениях задача падает, ODS не меняется."""
        conn = _conn()
        try:
            results = dq.run_stg_checks(conn, batch_id, get_current_context()["run_id"])
        except dq.DataQualityError as exc:
            raise AirflowFailException(str(exc)) from exc
        finally:
            conn.close()
        return len(results)

    @task
    def apply_customers_scd2(batch_id: str) -> dict:
        """STG -> ODS: история клиентов SCD2."""
        conn = _conn()
        try:
            return steps.apply_customers_scd2(conn, batch_id)
        finally:
            conn.close()

    @task
    def log_run(batch_id: str, scd2: dict, started_at: str) -> dict:
        """Фиксирует прогресс пакета и показатели слоёв (meta.batch_progress, meta.run_log)."""
        conn = _conn()
        try:
            return steps.log_run(conn, batch_id, get_current_context()["run_id"], scd2, started_at)
        finally:
            conn.close()

    # STG -> ODS: типизирующие представления и инкрементальная модель ods.orders
    dbt_run = BashOperator(task_id="dbt_run", bash_command=dbt_cmd("run"))
    # Проверки результата в ODS: unique / not_null / accepted_values / relationships / SCD2-инварианты
    dbt_test = BashOperator(task_id="dbt_test", bash_command=dbt_cmd("test"), retries=0)

    batch_id = resolve_batch()
    started_at = create_schemas()
    batch_id >> started_at

    load_orders = load_to_stg.override(task_id="load_orders_to_stg")("orders", batch_id)
    load_customers = load_to_stg.override(task_id="load_customers_to_stg")("customers", batch_id)
    started_at >> [load_orders, load_customers]

    checked = dq_check_stg(batch_id)
    [load_orders, load_customers] >> checked

    scd2 = apply_customers_scd2(batch_id)
    checked >> dbt_run >> scd2 >> dbt_test >> log_run(batch_id, scd2, started_at)


hw2_orders_pipeline()
