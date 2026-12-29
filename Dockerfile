# The official Airflow image plus the packages our DAGs need.
FROM apache/airflow:3.4.1
# Naming apache-airflow here stops pip from changing the Airflow version.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" openpyxl==3.1.5
