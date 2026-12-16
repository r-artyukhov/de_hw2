FROM apache/airflow:2.11.0-python3.11
COPY --chown=airflow:root requirements-airflow.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.11.txt
RUN mkdir -p /opt/airflow/batches
