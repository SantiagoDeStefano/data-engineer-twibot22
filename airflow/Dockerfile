FROM apache/airflow:3.0.0

USER root

# Install Java and Linux utilities
RUN apt-get update && \
  apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    procps && \
  rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Install Spark dependencies
RUN pip install --no-cache-dir \
  "apache-airflow==3.0.0" \
  "apache-airflow-providers-apache-spark==5.4.1" \
  "pyspark==3.5.3"

# Copy matching Hadoop S3A and Delta JARs
# from the existing Spark Docker image
COPY --from=twibot22-spark:3.5.3 --chown=airflow:0 \
  /opt/spark/jars/hadoop-aws-3.3.4.jar \
  /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
  /opt/spark/jars/delta-spark_2.12-3.2.1.jar \
  /opt/spark/jars/delta-storage-3.2.1.jar \
  /home/airflow/.local/lib/python3.12/site-packages/pyspark/jars/
