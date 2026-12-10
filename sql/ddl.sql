-- Идемпотентный DDL: схемы и таблицы, которые создаёт Airflow (не dbt).
-- dbt создаёт: stg.v_orders_typed, stg.v_customers_typed, ods.orders, ods.customers_current.

CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS meta;

-- ---------- STG: исходные данные "как есть", всё text ----------
CREATE TABLE IF NOT EXISTS stg.orders_raw (
    order_id     text,
    customer_id  text,
    order_ts     text,
    status       text,
    amount       text,
    currency     text,
    updated_at   text,
    is_deleted   text,
    batch_id     text        NOT NULL,
    source_file  text        NOT NULL,
    loaded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_orders_raw_batch ON stg.orders_raw (batch_id);

CREATE TABLE IF NOT EXISTS stg.customers_raw (
    customer_id  text,
    full_name    text,
    city         text,
    segment      text,
    batch_id     text        NOT NULL,
    source_file  text        NOT NULL,
    loaded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_customers_raw_batch ON stg.customers_raw (batch_id);

-- ---------- ODS: история клиентов (SCD2) ----------
-- Интервал действия полуоткрытый: [valid_from, valid_to).
CREATE TABLE IF NOT EXISTS ods.customers_scd2 (
    customer_sk      bigserial PRIMARY KEY,
    customer_id      bigint      NOT NULL,          -- бизнес-ключ
    full_name        text        NOT NULL,
    city             text,
    segment          text,
    row_hash         text        NOT NULL,          -- md5 по отслеживаемым атрибутам
    valid_from       date        NOT NULL,
    valid_to         date        NOT NULL DEFAULT DATE '9999-12-31',
    is_current       boolean     NOT NULL DEFAULT true,
    opened_by_batch  text        NOT NULL,
    closed_by_batch  text,
    loaded_at        timestamptz NOT NULL DEFAULT now(),
    CHECK (valid_from <= valid_to)
);
-- Не более одной актуальной версии на клиента — гарантия на уровне БД.
CREATE UNIQUE INDEX IF NOT EXISTS ux_customers_scd2_current
    ON ods.customers_scd2 (customer_id) WHERE is_current;

-- ---------- META: прогресс, журнал запусков, результаты проверок ----------
CREATE TABLE IF NOT EXISTS meta.batch_progress (
    batch_id         text PRIMARY KEY,
    batch_date       date        NOT NULL,
    status           text        NOT NULL,          -- success
    run_count        integer     NOT NULL DEFAULT 1,
    first_loaded_at  timestamptz NOT NULL DEFAULT now(),
    last_loaded_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS meta.run_log (
    run_log_id           bigserial PRIMARY KEY,
    airflow_run_id       text,
    batch_id             text        NOT NULL,
    finished_at          timestamptz NOT NULL DEFAULT now(),
    stg_orders_batch     bigint,     -- строк пакета в stg.orders_raw
    stg_customers_batch  bigint,     -- строк пакета в stg.customers_raw
    stg_orders_total     bigint,
    ods_orders_total     bigint,
    ods_orders_distinct  bigint,     -- count(distinct order_id)
    ods_orders_touched   bigint,     -- строк ODS, изменённых этим запуском
    scd2_versions_total  bigint,
    scd2_current_total   bigint,
    scd2_closed          bigint,     -- версий закрыто этим запуском
    scd2_opened          bigint,     -- версий открыто этим запуском
    scd2_action          text        -- applied | skipped_out_of_order
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    dq_result_id    bigserial PRIMARY KEY,
    airflow_run_id  text,
    batch_id        text        NOT NULL,
    check_name      text        NOT NULL,
    violations      bigint      NOT NULL,
    status          text        NOT NULL,           -- passed | failed
    checked_at      timestamptz NOT NULL DEFAULT now()
);
