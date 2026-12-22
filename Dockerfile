# Airflow image with the CDEBite pipeline code, DAG and dbt project baked in.
# NO secrets are copied into the image: credentials are passed at run time (see docker-compose.yml).
FROM apache/airflow:3.4.1-python3.12

ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12

# dbt lives in its OWN virtualenv: its pinned dependencies conflict with Airflow's.
USER root
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-core>=1.12,<1.13" "dbt-snowflake>=1.12,<1.13" \
 && chown -R airflow:0 /opt/dbt-venv
USER airflow

# Pipeline libraries, installed against Airflow's official constraints so they cannot break Airflow.
COPY --chown=airflow:0 requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# The `cdebite` Python package (extractors, loaders, alerts)
COPY --chown=airflow:0 pyproject.toml README.md /tmp/build/
COPY --chown=airflow:0 src /tmp/build/src
RUN pip install --no-cache-dir --no-deps /tmp/build \
    && rm -rf /tmp/build

# DAGs and the dbt project
COPY --chown=airflow:0 dags /opt/airflow/dags
COPY --chown=airflow:0 cdebite_dbt /opt/airflow/dbt

ENV DBT_BIN=/opt/dbt-venv/bin/dbt \
    DBT_PROJECT_DIR=/opt/airflow/dbt