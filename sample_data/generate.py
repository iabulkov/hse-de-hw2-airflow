"""Детерминированный генератор входных пакетов (seed фиксирован, персональных данных нет).

    python sample_data/generate.py

Создаёт sample_data/batches/<batch_id>/{orders,customers}.csv. Готовые файлы лежат в репозитории,
перегенерация даёт побайтно тот же результат.

Источник имитирует выгрузку интернет-магазина:
  * orders.csv    — журнал изменений заказов за день (новые и изменённые строки, флаг is_deleted);
  * customers.csv — полный срез справочника клиентов на дату пакета.
"""
import csv
import random
from pathlib import Path

OUT = Path(__file__).parent / "batches"
ORDERS_COLS = ["order_id", "customer_id", "order_ts", "status", "amount", "currency", "updated_at", "is_deleted"]
CUSTOMERS_COLS = ["customer_id", "full_name", "city", "segment"]
rnd = random.Random(42)


def amount():
    return f"{rnd.randint(500, 50000) / 100:.2f}"


def order(oid, cid, ts, status, amt=None, upd=None, deleted=0, cur="EUR"):
    return [oid, cid, ts, status, amt or amount(), cur, upd or ts, deleted]


def write(batch_id, name, cols, rows):
    path = OUT / batch_id
    path.mkdir(parents=True, exist_ok=True)
    with (path / f"{name}.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(cols)
        w.writerows(rows)


def customers(overrides=None, exclude=(), extra=()):
    cities = ["Madrid", "Barcelona", "Valencia", "Sevilla", "Bilbao", "Malaga", "Zaragoza", "Murcia"]
    segments = ["retail", "wholesale", "retail", "retail", "wholesale", "retail", "wholesale", "retail"]
    base = {i: [i, f"Customer {i:03d}", cities[i - 1], segments[i - 1]] for i in range(1, 9)}
    for row in extra:
        base[row[0]] = list(row)
    for cid, (col, value) in (overrides or {}).items():
        base[cid][CUSTOMERS_COLS.index(col)] = value
    return [row for cid, row in sorted(base.items()) if cid not in exclude]


# ---------- Пакет 1: начальная загрузка ----------
b1 = []
for n in range(20):
    oid = 1001 + n
    day = "2026-10-31" if n < 6 else "2026-11-01"
    ts = f"{day} {8 + n % 12:02d}:{(n * 7) % 60:02d}:00"
    b1.append(order(oid, 1 + n % 8, ts, ["new", "paid", "shipped"][n % 3]))
b1[4] = order(1005, 5, "2026-11-01 08:35:00", "paid", "149.90", upd="2026-11-01 18:00:00")
b1[9] = order(1010, 2, "2026-11-01 17:03:00", "new", "310.00")
write("2026-11-01", "orders", ORDERS_COLS, b1)
write("2026-11-01", "customers", CUSTOMERS_COLS, customers())

# ---------- Пакет 2: новые строки, обновления, опоздавшая и устаревшая записи, удаление ----------
b2 = [order(1021 + n, 1 + (n * 3) % 6, f"2026-11-02 {9 + n:02d}:{(n * 11) % 60:02d}:00",
            ["new", "paid"][n % 2]) for n in range(10)]
b2 += [
    b1[0],                                                                          # 1001: повтор без изменений
    order(1003, b1[2][1], b1[2][2], "delivered", b1[2][4], "2026-11-02 10:15:00"),  # смена статуса
    order(1007, b1[6][1], b1[6][2], "shipped", b1[6][4], "2026-11-02 11:40:00"),    # смена статуса
    order(1010, 2, "2026-11-01 17:03:00", "paid", "295.00", "2026-11-02 09:05:00"), # исправление суммы
    order(1012, b1[11][1], b1[11][2], "cancelled", b1[11][4], "2026-11-02 12:00:00", deleted=1),  # удаление
    order(1031, 4, "2026-10-31 23:50:00", "paid", "88.40", "2026-10-31 23:50:00"),  # опоздавшая запись
    order(1005, 5, "2026-11-01 08:35:00", "new", "149.90", "2026-11-01 09:00:00"),  # устаревшая версия
]
write("2026-11-02", "orders", ORDERS_COLS, b2)
c2 = customers(overrides={3: ("city", "Granada"), 5: ("segment", "retail")}, exclude=(7,),
               extra=[(9, "Customer 009", "Vigo", "wholesale")])
write("2026-11-02", "customers", CUSTOMERS_COLS, c2)

# ---------- Пакет 3: возврат удалённого клиента, ещё одно изменение ----------
b3 = [order(1032 + n, [9, 7, 1, 3, 7][n], f"2026-11-03 {10 + n:02d}:20:00", "new") for n in range(5)]
b3.append(order(1021, b2[0][1], b2[0][2], "shipped", b2[0][4], "2026-11-03 08:00:00"))
write("2026-11-03", "orders", ORDERS_COLS, b3)
c3 = customers(overrides={3: ("city", "Granada"), 5: ("segment", "retail"), 2: ("city", "Alicante")},
               extra=[(9, "Customer 009", "Vigo", "wholesale")])
write("2026-11-03", "customers", CUSTOMERS_COLS, c3)

# ---------- Плохой пакет: намеренные нарушения для демонстрации проверок качества ----------
bad = [
    order(1040, 1, "2026-11-04 10:00:00", "new", "50.00"),
    order(1040, 1, "2026-11-04 10:00:00", "paid", "50.00", "2026-11-04 11:00:00"),  # дубль ключа
    order("", 2, "2026-11-04 10:05:00", "new", "20.00"),                             # пустой ключ
    order(1041, 3, "2026-11-04 10:10:00", "paid", "-15.00"),                         # отрицательная сумма
    order(1042, 4, "2026-11-04 10:15:00", "refunded", "40.00"),                      # недопустимый статус
    order(1043, 5, "2026-11-04 10:20:00", "new", "abc"),                             # сумма не число
    order(1044, 999, "2026-11-04 10:25:00", "new", "10.00"),                         # нет такого клиента
    order(1045, 6, "2026-11-04 10:30:00", "new", "75.00"),
]
write("2026-11-04_bad", "orders", ORDERS_COLS, bad)
write("2026-11-04_bad", "customers", CUSTOMERS_COLS, c3)

print("OK:", ", ".join(sorted(p.name for p in OUT.iterdir())))
