FROM apache/airflow:2.8.1-python3.11

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-mongo \
    apache-airflow-providers-postgres \
    pymongo \
    psycopg2-binary \
    finnhub-python \
    python-dotenv

COPY dags/ /opt/airflow/dags/
