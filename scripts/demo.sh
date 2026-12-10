#!/usr/bin/env bash
# Полный сценарий демонстрации. Требуется поднятый стенд (make up) и ЧИСТОЕ хранилище (make clean && make up).
# Сохраняет логи запусков и результаты проверок в evidence/.
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p evidence

run_batch() {   # $1 = batch_id, $2 = метка запуска
  local log="evidence/run_${1}_${2}.log"
  docker compose exec -T airflow-scheduler \
    airflow dags test hw2_orders_pipeline -c "{\"batch_id\": \"$1\"}" > "$log" 2>&1
  local code=$?
  echo "batch_id=$1 запуск=$2 exit_code=$code  (лог: $log)"
  return $code
}

snapshot() {    # $1 = имя файла
  docker compose exec -T dwh sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f -' \
    < sql/read_layers.sql > "evidence/$1" 2>&1
  echo "  снимок слоёв: evidence/$1"
}

echo "== 1. Начальная загрузка: пакет 2026-11-01 =="
run_batch 2026-11-01 first  && snapshot 01_after_batch1_first.txt
echo "== 2. Повтор того же пакета =="
run_batch 2026-11-01 repeat && snapshot 02_after_batch1_repeat.txt
echo "== 3. Инкремент: пакет 2026-11-02 =="
run_batch 2026-11-02 first  && snapshot 03_after_batch2_first.txt
echo "== 4. Повтор пакета 2026-11-02 =="
run_batch 2026-11-02 repeat && snapshot 04_after_batch2_repeat.txt
echo "== 5. Инкремент: пакет 2026-11-03 =="
run_batch 2026-11-03 first  && snapshot 05_after_batch3_first.txt
echo "== 6. Повтор старого пакета 2026-11-01 после более новых =="
run_batch 2026-11-01 late_repeat && snapshot 06_after_old_batch_repeat.txt
echo "== 7. Плохой пакет: проверки качества должны уронить задачу dq_check_stg =="
if run_batch 2026-11-04_bad dq_fail; then
  echo "ОШИБКА: плохой пакет прошёл проверки"; exit 1
fi
snapshot 07_after_bad_batch.txt
grep -h "не прошёл проверки качества" evidence/run_2026-11-04_bad_dq_fail.log | tail -1 | cut -c1-400

echo
echo "Готово. Сравнение до/после повтора: evidence/01_* и evidence/02_*, evidence/03_* и evidence/04_*."
