# Airflow plus our pipeline code's libraries.
# The pipeline gets its OWN virtualenv so its pinned versions (pandas, dbt,
# SQLAlchemy, ...) can never clash with the versions Airflow itself needs.
FROM apache/airflow:3.4.1-python3.12

COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /home/airflow/pipeline-venv \
 && /home/airflow/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
