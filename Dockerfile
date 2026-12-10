ARG AIRFLOW_IMAGE=apache/airflow:2.11.2-python3.11
FROM ${AIRFLOW_IMAGE}

# dbt ставится в отдельное виртуальное окружение: его зависимости не пересекаются с Airflow.
USER root
RUN mkdir -p /opt/dbt_venv && chown -R airflow:0 /opt/dbt_venv
USER airflow

COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt_venv \
 && /opt/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
