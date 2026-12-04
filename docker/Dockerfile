# Local platform image: Airflow 3 + PySpark/Delta (Java 17) + an isolated dbt virtualenv.
ARG AIRFLOW_VERSION=3.1.0
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Shared Spark config (Delta, warehouse, metastore, jar cache) for PySpark jobs and dbt.
# The jar cache is group-writable because compose may run the container as the host uid
# (always with gid 0, as the official Airflow image expects).
COPY docker/spark-defaults.conf /opt/spark-conf/spark-defaults.conf
RUN mkdir -p /opt/ivy && chown airflow:root /opt/ivy && chmod -R g+rwX /opt/ivy /opt/spark-conf
ENV SPARK_CONF_DIR=/opt/spark-conf

# dbt lives in its own venv so its dependency pins never fight Airflow's constraints.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core>=1.9,<2" "dbt-spark[session]>=1.9,<2" "dbt-databricks>=1.9,<2" \
      "pyspark>=4.0,<4.1" "openlineage-dbt" \
 && chown -R airflow: /opt/dbt-venv

USER airflow
COPY --chown=airflow:root pyproject.toml README.md /opt/project/
COPY --chown=airflow:root src /opt/project/src
# Tasks run with /opt/project as working directory (Spark/Derby write derby.log there) and
# may run as the host uid with gid 0, so the directory must be group-writable.
USER root
RUN chmod -R g+rwX /opt/project
USER airflow
RUN pip install --no-cache-dir -e "/opt/project[spark]" \
      apache-airflow-providers-databricks \
      apache-airflow-providers-openlineage

# Pre-fetch Delta jars into the Ivy cache so the first Spark task does not download them.
RUN python -c "from mobility.spark.session import get_spark; get_spark('warmup').stop()" \
 && chmod -R g+rwX /opt/ivy

ENV MOBILITY_PROJECT_DIR=/opt/project \
    DBT_BIN=/opt/dbt-venv/bin/dbt
