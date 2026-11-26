# Custom Airflow image: Airflow + Java (for Spark) + PySpark + GCS connector + dbt
FROM apache/airflow:3.4.0-python3.12

USER root

# Java is required by PySpark (Spark runs on the JVM).
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# dbt lives in its own virtualenv so its dependencies never clash with Airflow's.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-clickhouse==1.10.3"

USER airflow

# Python packages for Airflow tasks (pinned Airflow version stops pip from upgrading it).
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt

# Google Cloud Storage connector for Spark, dropped into PySpark's own jars folder
# so Spark can read/write gs:// paths without extra --jars flags.
ARG GCS_CONNECTOR_VERSION=4.0.4
RUN PYSPARK_JARS="$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && curl -fsSL -o "${PYSPARK_JARS}/gcs-connector-shaded.jar" \
    "https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/${GCS_CONNECTOR_VERSION}/gcs-connector-${GCS_CONNECTOR_VERSION}-shaded.jar"
