# Короткие команды. Всё то же самое можно выполнить вручную — см. README.
SHELL := /bin/bash
BATCH ?= 2026-11-01
AIRFLOW := docker compose exec -T airflow-scheduler airflow
PSQL := docker compose exec -T dwh sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -f -'

.PHONY: up down clean run trigger check demo data

up:            ## собрать образ и поднять Airflow + DWH
	docker compose up -d --build

down:          ## остановить (данные сохраняются)
	docker compose down

clean:         ## остановить и удалить все данные
	docker compose down -v

run:           ## синхронный запуск пакета: make run BATCH=2026-11-02
	$(AIRFLOW) dags test hw2_orders_pipeline -c '{"batch_id": "$(BATCH)"}'

trigger:       ## запуск через планировщик (виден в UI): make trigger BATCH=2026-11-02
	$(AIRFLOW) dags trigger hw2_orders_pipeline --conf '{"batch_id": "$(BATCH)"}'

check:         ## прочитать результат каждого слоя и показатели повторов
	$(PSQL) < sql/read_layers.sql

demo:          ## полный сценарий сдачи, результаты -> evidence/
	bash scripts/demo.sh

data:          ## перегенерировать входные пакеты (результат детерминирован)
	python3 sample_data/generate.py
