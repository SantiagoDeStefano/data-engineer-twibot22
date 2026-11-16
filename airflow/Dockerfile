# airflow/Dockerfile: Airflow image for K8s, DAGs baked in.
# Spark jobs run as pods (spark-submit --deploy-mode cluster), so no Delta/S3 jars needed here.
FROM apache/airflow:3.0.0

USER root
RUN apt-get update && \
  apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
  rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
RUN pip install --no-cache-dir \
  "apache-airflow==3.0.0" \
  "apache-airflow-providers-apache-spark==5.4.1" \
  "pyspark==3.5.3"

COPY --chown=airflow:0 dags/ /opt/airflow/dags/
