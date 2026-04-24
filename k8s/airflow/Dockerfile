# Airflow image containing the team's DAGs.
# Build context must be PRJ/ (so we can COPY from postgres_/).
#   docker build -f k8s/airflow/Dockerfile -t localhost:32000/airflow-dags:latest .
FROM apache/airflow:2.8.1-python3.11

USER airflow

COPY postgres_/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN grep -v '^pymongo==' /tmp/requirements-airflow.txt > /tmp/requirements-airflow-constrained.txt \
    && pip install --no-cache-dir \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.1/constraints-3.11.txt" \
        -r /tmp/requirements-airflow-constrained.txt \
        apache-airflow-providers-mongo \
        apache-airflow-providers-postgres

COPY postgres_/dags/ /opt/airflow/dags/
