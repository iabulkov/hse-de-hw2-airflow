# ДЗ2. Хранилище STG → ODS и оркестрация в Apache Airflow

## Задача

Пайплайн под управлением Airflow ежедневно забирает пакеты данных интернет-магазина (заказы и справочник клиентов), сохраняет их «как есть» в слое STG и переносит в очищенный типизированный слой ODS:

- заказы — **инкрементально** (новые и изменённые строки, dbt incremental);
- клиенты — с **историей изменений SCD2**;
- перед изменением ODS пакет проходит **проверки качества**; плохой пакет роняет задачу и в ODS не попадает.

| Критерий | Что реализовано | Где смотреть |
|---|---|---|
| DAG и декомпозиция | 9 задач, явные зависимости, TaskFlow + BashOperator | `dags/hw2_orders_pipeline.py` |
| Слои | STG (сырые) → ODS (типизированные) + служебная схема META | раздел «Слои» |
| Перенос между слоями | источник → STG → ODS, всё запускает DAG | раздел «DAG» |
| Способ загрузки | инкрементальная (вариант на 2 балла) | раздел «Инкрементальная загрузка» |
| Повторный запуск | два запуска одного `batch_id`, показатели до/после | раздел «Повторный запуск» |
| Воспроизводимость | Docker Compose, `.env.example`, `make demo` | раздел «Запуск» |
| Качество данных | 13 проверок в STG + 12 тестов dbt в ODS, плохой пакет | раздел «Проверки качества» |
| Доп.: SCD2 | `ods.customers_scd2` | раздел «SCD2» |
| Доп.: dbt | модели, `source`/`ref`, материализации, запуск из DAG | раздел «dbt» |

## Связь с ДЗ1

ДЗ1 не завершено, поэтому по условию задания здесь реализован небольшой самостоятельный работающий пайплайн, выполняющий требования ДЗ2.

Выбор данных и инструментов: для демонстрации инкремента, повторов, опоздавших записей, удалений и SCD2 нужен источник, в котором эти ситуации гарантированно есть и воспроизводятся у проверяющего. Поэтому вход — небольшие синтетические CSV-пакеты с фиксированным содержимым, а хранилище — PostgreSQL, где удобно показать схемы-слои, транзакции и ограничения.

## Источник

Источник имитирует ежедневную выгрузку интернет-магазина. Один пакет = каталог `sample_data/batches/<batch_id>/` с двумя файлами:

| Файл | Содержимое | Гранулярность |
|---|---|---|
| `orders.csv` | журнал изменений заказов за день: новые и изменённые строки, флаг `is_deleted` | одна строка — состояние одного заказа на момент `updated_at` |
| `customers.csv` | **полный срез** справочника клиентов на дату пакета | одна строка — один клиент |

`batch_id` — дата пакета с необязательным суффиксом (`2026-11-01`, `2026-11-04_bad`). Файлы лежат в репозитории и зафиксированы; `python3 sample_data/generate.py` воссоздаёт их побайтно (seed фиксирован). Персональных данных нет: клиенты называются `Customer 001` и т. д.

| Пакет | Что в нём |
|---|---|
| `2026-11-01` | начальная загрузка: 20 заказов, 8 клиентов |
| `2026-11-02` | 17 строк заказов: 10 новых, 3 обновления, 1 удаление (`is_deleted=1`), 1 опоздавшая запись (заказ от 31.10), 1 повтор без изменений, 1 устаревшая версия; клиенты: смена города, смена сегмента, 1 новый, 1 исчез из среза |
| `2026-11-03` | 5 новых заказов, 1 обновление; клиенты: ещё одна смена города, возврат исчезнувшего клиента |
| `2026-11-04_bad` | намеренные нарушения: дубль ключа, пустой ключ, отрицательная и нечисловая сумма, недопустимый статус, несуществующий клиент |

## Слои

```mermaid
flowchart LR
    subgraph SRC[Источник]
        f1[orders.csv]
        f2[customers.csv]
    end
    subgraph STG[stg — сырые данные]
        s1[(orders_raw)]
        s2[(customers_raw)]
        v1[/v_orders_typed/]
        v2[/v_customers_typed/]
    end
    subgraph ODS[ods — очищенные и типизированные]
        o1[(orders)]
        o2[(customers_scd2)]
        o3[/customers_current/]
    end
    subgraph META[meta]
        m1[(dq_results)]
        m2[(batch_progress, run_log)]
    end
    f1 -- "load_orders_to_stg: delete + copy по batch_id" --> s1
    f2 -- "load_customers_to_stg: delete + copy по batch_id" --> s2
    s1 & s2 -- dq_check_stg --> m1
    s1 --> v1 -- "dbt_run: incremental, только изменения" --> o1
    s2 --> v2 -- "apply_customers_scd2: закрыть / открыть версии" --> o2
    o2 --> o3
    o1 & o2 -- log_run --> m2
```

Слои — схемы одной БД PostgreSQL (`dwh`). Слой витрин не создаётся (он в ДЗ3).

### STG — исходные данные

Назначение: неизменённая копия каждого пакета для повторной обработки и разбора ошибок. Все бизнес-поля — `text`, ничего не отбрасывается и не преобразуется.

**`stg.orders_raw`** — гранулярность: строка файла `orders.csv` в пакете. Ключ: (`batch_id`, `order_id`) — логический, без ограничения, чтобы плохой пакет с дублями тоже загрузился и был проверен.

| Поле | Тип | Описание |
|---|---|---|
| `order_id`, `customer_id`, `order_ts`, `status`, `amount`, `currency`, `updated_at`, `is_deleted` | `text` | поля источника без изменений |
| `batch_id` | `text not null` | идентификатор пакета |
| `source_file` | `text not null` | путь файла внутри пакета |
| `loaded_at` | `timestamptz not null` | время загрузки |

**`stg.customers_raw`** — гранулярность: клиент в срезе пакета. Ключ: (`batch_id`, `customer_id`). Поля: `customer_id`, `full_name`, `city`, `segment` (`text`) и те же `batch_id`, `source_file`, `loaded_at`.

Обновление STG: накопление пакетов; внутри пакета — полная замена по `batch_id` (`DELETE … WHERE batch_id` + `COPY` в одной транзакции). Повторная загрузка пакета не меняет число строк.

**`stg.v_orders_typed`, `stg.v_customers_typed`** — представления dbt над сырыми таблицами: приведение типов, `trim`/`lower`/`upper`, расчёт `row_hash`. Приведение безопасное: значение, не подходящее под формат, даёт `NULL`, а не ошибку.

### ODS — очищенные типизированные данные

**`ods.orders`** — последнее известное состояние заказа. Гранулярность: один заказ. Ключ: `order_id` (уникальный индекс). Обновление: инкрементально, только новые и изменённые строки пакета.

| Поле | Тип | Описание |
|---|---|---|
| `order_id` | `bigint` | ключ |
| `customer_id` | `bigint` | ссылка на клиента (`ods.customers_scd2.customer_id`) |
| `order_ts` | `timestamp` | время заказа |
| `order_date` | `date` | дата заказа |
| `status` | `text` | `new / paid / shipped / delivered / cancelled` |
| `amount` | `numeric(12,2)` | сумма, ≥ 0 |
| `currency` | `text` | код валюты |
| `is_deleted` | `boolean` | мягкое удаление в источнике |
| `source_updated_at` | `timestamp` | время изменения в источнике |
| `row_hash` | `text` | md5 по бизнес-атрибутам |
| `batch_id` | `text` | пакет, из которого пришла текущая версия строки |
| `loaded_at` | `timestamptz` | когда строка последний раз менялась в ODS |

**`ods.customers_scd2`** — история клиентов. Гранулярность: версия клиента. Суррогатный ключ `customer_sk`, бизнес-ключ `customer_id`. Обновление: SCD2 по сравнению с полным срезом пакета.

| Поле | Тип | Описание |
|---|---|---|
| `customer_sk` | `bigserial` | первичный ключ версии |
| `customer_id` | `bigint not null` | бизнес-ключ |
| `full_name`, `city`, `segment` | `text` | отслеживаемые атрибуты |
| `row_hash` | `text not null` | md5 по отслеживаемым атрибутам |
| `valid_from`, `valid_to` | `date not null` | интервал действия `[valid_from, valid_to)`; открытая версия — `9999-12-31` |
| `is_current` | `boolean not null` | признак актуальной версии |
| `opened_by_batch`, `closed_by_batch` | `text` | пакеты, открывший и закрывший версию |
| `loaded_at` | `timestamptz` | время вставки версии |

Частичный уникальный индекс `(customer_id) WHERE is_current` не даёт БД сохранить две актуальные версии.

**`ods.customers_current`** — представление dbt: актуальные версии клиентов.

### META — служебные таблицы

| Таблица | Назначение |
|---|---|
| `meta.batch_progress` | прогресс: какие пакеты успешно применены, сколько раз, когда |
| `meta.run_log` | показатели слоёв после каждого запуска (основа сравнения «до/после») |
| `meta.dq_results` | результат каждой проверки качества в каждом запуске |

## DAG

`hw2_orders_pipeline`, запуск вручную с параметром `batch_id`.

```text
resolve_batch → create_schemas → load_orders_to_stg    ┐
                               → load_customers_to_stg ┴→ dq_check_stg → dbt_run → apply_customers_scd2 → dbt_test → log_run
```

| Задача | Тип | Что делает |
|---|---|---|
| `resolve_batch` | TaskFlow | фиксирует вход: проверяет формат `batch_id`, наличие файлов и заголовки |
| `create_schemas` | TaskFlow | идемпотентный DDL (`sql/ddl.sql`) |
| `load_orders_to_stg`, `load_customers_to_stg` | TaskFlow | источник → STG, параллельно |
| `dq_check_stg` | TaskFlow | критические проверки пакета; при нарушении задача `failed`, ODS не меняется |
| `dbt_run` | BashOperator | STG → ODS: типизирующие представления и инкрементальная модель `ods.orders` |
| `apply_customers_scd2` | TaskFlow | STG → ODS: история клиентов (`sql/scd2_close.sql`, `sql/scd2_open.sql`) |
| `dbt_test` | BashOperator | проверки результата в ODS |
| `log_run` | TaskFlow | прогресс и показатели в META |

Повторные попытки: у задач загрузки и преобразований `retries=2` с паузой 30 секунд (это безопасно, каждая задача идемпотентна и работает в одной транзакции). У `resolve_batch`, `dq_check_stg` и `dbt_test` повторов нет: ошибка в данных от повтора не исчезнет. `max_active_runs=1` — пакеты применяются по одному.

Логика задач вынесена в `src/hw2_pipeline/`, подключение к хранилищу — Airflow Connection `dwh_postgres`.

## Запуск

Нужны Docker с Docker Compose и `make` (вместо `make` можно выполнять команды из `Makefile` вручную).

```bash
git clone https://github.com/iabulkov/hse-de-hw2-airflow.git
cd hse-de-hw2-airflow
cp .env.example .env        # при желании поменяйте пароли
make up                     # docker compose up -d --build; первый раз несколько минут
```

Интерфейс Airflow: <http://localhost:8080>, логин и пароль — `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` из `.env`.

Параметр запуска один — `batch_id` (имя каталога в `sample_data/batches`):

```bash
make run BATCH=2026-11-01       # синхронно: airflow dags test hw2_orders_pipeline -c '{"batch_id": "2026-11-01"}'
make trigger BATCH=2026-11-01   # через планировщик: airflow dags trigger … --conf '{"batch_id": "2026-11-01"}'
```

Либо в интерфейсе: DAG `hw2_orders_pipeline` → Trigger DAG w/ config → поле `batch_id`.

Полный сценарий сдачи на чистом хранилище (все запуски, повторы, плохой пакет; результаты сохраняются в `evidence/`):

```bash
make clean && make up
make demo
```

Остановка: `make down` (данные сохраняются) или `make clean` (с удалением томов).

Настройки и секреты: всё берётся из `.env`, который исключён из Git; в репозитории только `.env.example` с заглушками. Подключение к хранилищу передаётся в Airflow переменной `AIRFLOW_CONN_DWH_POSTGRES`, в dbt — переменными `DWH_*` (`dbt/profiles.yml` секретов не содержит).

### Чтение результата каждого слоя

```bash
make check      # все запросы из sql/read_layers.sql
```

Отдельные запросы (`docker compose exec dwh psql -U dwh -d dwh`, либо с хоста на порту `DWH_HOST_PORT`):

```sql
-- STG
SELECT batch_id, count(*) FROM stg.orders_raw GROUP BY 1 ORDER BY 1;
SELECT * FROM stg.customers_raw WHERE batch_id = '2026-11-02';
-- ODS
SELECT * FROM ods.orders ORDER BY order_id;
SELECT count(*) AS rows, count(DISTINCT order_id) AS keys FROM ods.orders;
SELECT * FROM ods.customers_scd2 ORDER BY customer_id, valid_from;
SELECT * FROM ods.customers_current ORDER BY customer_id;
-- META
SELECT * FROM meta.batch_progress ORDER BY batch_date;
SELECT * FROM meta.run_log ORDER BY run_log_id;
SELECT * FROM meta.dq_results ORDER BY dq_result_id DESC;
```

## Инкрементальная загрузка

Инкремент реализован на переходе **STG → ODS**; STG накапливает пакеты.

| Вопрос | Решение |
|---|---|
| Ключ | `order_id` для заказов, `customer_id` для клиентов |
| Граница отбора | `batch_id`: из STG берутся только строки обрабатываемого пакета (`WHERE batch_id = var('batch_id')`) |
| Хранение прогресса | `meta.batch_progress` (пакет, статус, число запусков, время); для клиентов граница истории — `max(valid_from)` в `ods.customers_scd2` |
| Применение изменений | заказы: строка попадает в ODS, только если такого `order_id` ещё нет либо отличается `row_hash`; dbt заменяет её по ключу (`delete+insert`). Клиенты: сравнение ключа и `row_hash` со срезом, см. «SCD2» |
| Обновления | изменённая строка заменяет прежнюю по `order_id`; дублей не возникает |
| Опоздавшие записи | заказ с давней датой, пришедший в позднем пакете, вставляется как обычная новая строка (пример: `1031` от 31.10 в пакете 02.11). Версия, у которой `updated_at` старше уже лежащей в ODS, игнорируется (пример: `1005` в пакете 02.11) |
| Удаления | заказы: источник присылает строку с `is_deleted=1`, в ODS это мягкое удаление — строка остаётся с флагом (пример: `1012`). Физически исчезнувшие заказы не отслеживаются: файл — журнал изменений, а не срез. Клиенты: исчезновение из полного среза закрывает актуальную версию |
| Повтор старого пакета | заказы защищены сравнением `updated_at`; SCD2 для пакета старше границы истории пропускается с предупреждением в логе |

Сценарий на трёх разных пакетах с повторами (`make demo`, значения из `meta.run_log`; входные данные фиксированы, поэтому числа воспроизводятся):

| # | `batch_id` | Строк пакета в STG | Строк в `ods.orders` | Уникальных `order_id` | Изменено строк ODS | Версий SCD2 | Актуальных | Закрыто / открыто |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | `2026-11-01` | 20 | 20 | 20 | 20 | 8 | 8 | 0 / 8 |
| 2 | `2026-11-01` повтор | 20 | 20 | 20 | **0** | 8 | 8 | 0 / 0 |
| 3 | `2026-11-02` | 17 | 31 | 31 | 15 | 11 | 8 | 3 / 3 |
| 4 | `2026-11-02` повтор | 17 | 31 | 31 | **0** | 11 | 8 | 0 / 0 |
| 5 | `2026-11-03` | 6 | 36 | 36 | 6 | 13 | 9 | 1 / 2 |
| 6 | `2026-11-01` повтор после новых | 20 | 36 | 36 | **0** | 13 | 9 | SCD2 пропущен |

В запуске 3 из 17 строк пакета применено 15: строка `1001` пришла без изменений, строка `1005` — устаревшая.

## Повторный запуск

Вход фиксирован: `batch_id` и файлы пакета в репозитории. Проверка — запуски 1 и 2 (а также 3 и 4) из таблицы выше:

```bash
make run BATCH=2026-11-01 && make check    # после первого запуска
make run BATCH=2026-11-01 && make check    # после второго запуска
```

| Показатель | После 1-го запуска | После 2-го запуска |
|---|---:|---:|
| строк пакета в `stg.orders_raw` | 20 | 20 |
| строк в `ods.orders` | 20 | 20 |
| `count(DISTINCT order_id)` | 20 | 20 |
| дублей ключа | 0 | 0 |
| строк ODS, изменённых запуском | 20 | 0 |
| версий в `ods.customers_scd2` / актуальных | 8 / 8 | 8 / 8 |
| `max(loaded_at)` в `ods.orders` | T1 | T1 (не изменился) |

Почему повтор безопасен: STG заменяет пакет по `batch_id`; в ODS попадают только строки с отличающимся `row_hash`; SCD2 сравнивает срез с актуальными версиями и при совпадении ничего не делает. Каждая задача выполняется в одной транзакции, поэтому повтор после сбоя на любом шаге даёт тот же результат.

## Проверки качества

Проверки выполняются при каждом запуске в двух местах.

**1. `dq_check_stg` — контроль пакета до изменения ODS** (`src/hw2_pipeline/dq.py`, SQL). Любое нарушение критично: результаты записываются в `meta.dq_results`, задача завершается со статусом `failed`, последующие задачи не выполняются.

| Вид | Проверки |
|---|---|
| непустой пакет | `orders.batch_not_empty`, `customers.batch_not_empty` |
| not_null + формат | `order_id`, `customer_id` — целые; `full_name` заполнено; отметки времени в формате `YYYY-MM-DD HH:MM:SS`; `is_deleted` ∈ {0, 1} |
| unique | `order_id` и `customer_id` уникальны внутри пакета |
| диапазон | `amount` — число ≥ 0 |
| допустимые значения | `status` ∈ {new, paid, shipped, delivered, cancelled} |
| ссылка на справочник | клиент заказа есть в срезе пакета или в истории ODS |

**2. `dbt_test` — контроль результата в ODS** (`dbt/models/ods/schema.yml`, `dbt/tests/`): `unique` и `not_null` для `ods.orders.order_id`, `not_null` для `customer_id`, `amount`, `source_updated_at`, `accepted_values` для `status`, `relationships` заказ → клиент, `amount >= 0`, `unique`/`not_null` для `customers_current.customer_id`, а также инварианты SCD2: одна актуальная версия и непересекающиеся интервалы.

Карантин не используется: пакет принимается или отклоняется целиком. Отклонённый пакет остаётся в STG для разбора, после исправления файла его запускают повторно с тем же `batch_id`.

**Успех:** в логах `dq_check_stg` — 13 строк `PASSED`, в логах `dbt_test` — `PASS=12 WARN=0 ERROR=0`.

**Обнаружение нарушения:**

```bash
make run BATCH=2026-11-04_bad    # завершается с ошибкой, задача dq_check_stg — failed
```

```text
AirflowFailException: Пакет 2026-11-04_bad не прошёл проверки качества (5 из 13):
orders.order_id.not_null_integer=1; orders.order_id.unique_in_batch=1;
orders.amount.numeric_non_negative=2; orders.status.accepted_values=1;
orders.customer_id.exists_in_customers=1. ODS не изменён.
```

`ods.orders` после этого запуска по-прежнему содержит 36 строк, в `meta.dq_results` — 5 строк со статусом `failed` для этого пакета.

## SCD2

Сущность — клиент, таблица `ods.customers_scd2`, бизнес-ключ `customer_id`, отслеживаемые атрибуты `full_name`, `city`, `segment`.

Алгоритм (`sql/scd2_close.sql` + `sql/scd2_open.sql`, одна транзакция):

1. закрыть актуальные версии, для которых в срезе пакета нет строки с тем же ключом и тем же `row_hash` (атрибут изменился либо клиент исчез): `valid_to = дата пакета`, `is_current = false`;
2. открыть версии для клиентов среза, у которых нет актуальной версии (новые, изменённые, вернувшиеся): `valid_from = дата пакета`.

- **Время истории** — дата пакета (бизнес-дата среза из `batch_id`), а не время загрузки: повторный запуск в другой день даёт те же интервалы.
- **Интервалы** полуоткрытые `[valid_from, valid_to)`: `valid_to` закрытой версии равен `valid_from` следующей, пересечений нет.
- **Удаления**: клиент, исчезнувший из среза, остаётся без актуальной версии; при возврате открывается новая версия, в истории виден разрыв.
- **Повтор**: срез совпадает с актуальными версиями — ни одна версия не закрывается и не открывается.
- **Гарантии**: частичный уникальный индекс в БД и два теста dbt (`scd2_single_current_version`, `scd2_no_overlapping_intervals`).

Фрагмент истории после трёх пакетов (`SELECT … FROM ods.customers_scd2 ORDER BY customer_id, valid_from`):

| customer_id | city | segment | valid_from | valid_to | is_current | Что произошло |
|---:|---|---|---|---|---|---|
| 2 | Barcelona | wholesale | 2026-11-01 | 2026-11-03 | false | |
| 2 | Alicante | wholesale | 2026-11-03 | 9999-12-31 | true | смена города в пакете 03.11 |
| 3 | Valencia | retail | 2026-11-01 | 2026-11-02 | false | |
| 3 | Granada | retail | 2026-11-02 | 9999-12-31 | true | смена города в пакете 02.11 |
| 5 | Bilbao | wholesale | 2026-11-01 | 2026-11-02 | false | |
| 5 | Bilbao | retail | 2026-11-02 | 9999-12-31 | true | смена сегмента |
| 7 | Zaragoza | wholesale | 2026-11-01 | 2026-11-02 | false | исчез из среза 02.11 |
| 7 | Zaragoza | wholesale | 2026-11-03 | 9999-12-31 | true | вернулся 03.11 |
| 9 | Vigo | wholesale | 2026-11-02 | 9999-12-31 | true | новый клиент |

Повтор пакета `2026-11-02` (запуск 4): закрыто 0, открыто 0, версий по-прежнему 11.

## dbt

Проект `dbt/`, dbt-core 1.8 + dbt-postgres, установлен в образе в отдельное окружение `/opt/dbt_venv`.

| Модель | Материализация | Зависимости | Зачем так |
|---|---|---|---|
| `stg.v_orders_typed` | `view` | `source('stg', 'orders_raw')` | типизация без второй копии сырых данных |
| `stg.v_customers_typed` | `view` | `source('stg', 'customers_raw')` | то же; из него читает SCD2 |
| `ods.orders` | `incremental` (`delete+insert`, `unique_key=order_id`) | `ref('v_orders_typed')` | применяются только изменения пакета |
| `ods.customers_current` | `view` | `source('ods_history', 'customers_scd2')` | актуальный срез поверх истории |

Запуск из DAG: задачи `dbt_run` (`dbt run --vars '{"batch_id": "<пакет>"}'`) и `dbt_test` (`dbt test …`). `batch_id` передаётся через XCom из `resolve_batch`.

## Демонстрация

Каталог `evidence/` заполнен командой `make demo` (Airflow 2.11.2, Docker Compose):

| Файл | Что показывает |
|---|---|
| `run_<batch_id>_<метка>.log` | полный лог запуска DAG со всеми задачами |
| `01_after_batch1_first.txt`, `02_after_batch1_repeat.txt` | слои до и после повтора пакета `2026-11-01` |
| `03_…`, `04_…` | то же для пакета `2026-11-02` |
| `05_…`, `06_…` | пакет `2026-11-03` и повтор старого пакета |
| `07_after_bad_batch.txt` | состояние после плохого пакета, результаты проверок |
| `graph.jpg` | скриншот Graph из интерфейса Airflow (первый запуск пакета `2026-11-01`) |

![Graph DAG](evidence/graph.jpg)

## Структура

```text
./
  README.md  .env.example  .gitignore  docker-compose.yml  Dockerfile  Makefile
  requirements.txt  requirements-dbt.txt
  dags/hw2_orders_pipeline.py     # DAG
  src/hw2_pipeline/               # шаги пайплайна и проверки качества
  sql/                            # DDL, SCD2, запросы чтения слоёв
  dbt/                            # модели и тесты dbt
  sample_data/                    # генератор и готовые пакеты
  scripts/demo.sh                 # сценарий демонстрации
  evidence/                       # логи и результаты проверок
```
