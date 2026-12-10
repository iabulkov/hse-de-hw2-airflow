import os
import re
from datetime import date
from pathlib import Path

# Каталоги внутри контейнера Airflow; для локального запуска переопределяются переменными окружения.
PROJECT_DIR = Path(os.environ.get("HW2_PROJECT_DIR", "/opt/airflow"))
DATA_DIR = Path(os.environ.get("HW2_DATA_DIR", PROJECT_DIR / "sample_data" / "batches"))
SQL_DIR = Path(os.environ.get("HW2_SQL_DIR", PROJECT_DIR / "sql"))

# batch_id = дата пакета + необязательный суффикс: 2026-11-01, 2026-11-03_bad
BATCH_ID_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})(_[a-z0-9]+)?$")

ORDERS_COLUMNS = [
    "order_id", "customer_id", "order_ts", "status",
    "amount", "currency", "updated_at", "is_deleted",
]
CUSTOMERS_COLUMNS = ["customer_id", "full_name", "city", "segment"]

ALLOWED_STATUSES = ("new", "paid", "shipped", "delivered", "cancelled")


def parse_batch_id(batch_id: str) -> date:
    """Проверяет формат batch_id и возвращает дату пакета."""
    match = BATCH_ID_RE.match(batch_id or "")
    if not match:
        raise ValueError(
            f"Некорректный batch_id={batch_id!r}; ожидается YYYY-MM-DD или YYYY-MM-DD_suffix"
        )
    return date.fromisoformat(match.group(1))


def batch_dir(batch_id: str) -> Path:
    return DATA_DIR / batch_id
