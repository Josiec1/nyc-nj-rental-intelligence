# The official Airflow image plus Java, Spark and the packages our DAGs need.
FROM apache/airflow:3.4.1

USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends default-jre-headless \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*
USER airflow
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Naming apache-airflow here stops pip from changing the Airflow version.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
  openpyxl==3.1.5 pyspark==4.1.4 shapely==2.2.0

# dbt gets its own environment, because its packages clash with those of Airflow.
RUN python -m venv /home/airflow/dbt_venv \
  && PIP_USER=false /home/airflow/dbt_venv/bin/pip install --no-cache-dir \
    dbt-core==1.12.8 dbt-snowflake==1.12.6 dbt-duckdb==1.12.0
