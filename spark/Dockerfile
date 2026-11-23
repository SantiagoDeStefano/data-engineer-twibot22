# spark/Dockerfile: build from repo root:
#   docker build -f spark/Dockerfile -t spark-jobs:latest .
FROM apache/spark:3.5.3-python3
USER root

# Install Python 3.12 for Spark
COPY --from=ghcr.io/astral-sh/uv:0.13.5 \
    /uv /uvx /usr/local/bin/

ENV UV_PYTHON_INSTALL_DIR=/opt/uv/python
ENV UV_PYTHON_BIN_DIR=/usr/local/bin

RUN uv python install 3.12 && \
    /usr/local/bin/python3.12 --version

# Download jars
RUN cd /opt/spark/jars && \
    curl -fSLO https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fSLO https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    curl -fSLO https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar && \
    curl -fSLO https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar && \
    ls -la delta-spark_2.12-3.2.1.jar delta-storage-3.2.1.jar

RUN pip install --no-cache-dir --no-deps delta-spark==3.2.1
RUN python3 --version && \
    pip install --no-cache-dir numpy==1.24.4 pandas==2.0.3 pyarrow==16.1.0 && \
    pip install --no-cache-dir torch==2.4.1 --index-url https://download.pytorch.org/whl/cpu

# TwiBot-22 jobs (to_delta.py, twibot22_to_pt.py, modules/) + crawled medallion code (config/, bronze/, silver/, gold/)
COPY spark/ /opt/spark/work-dir/
COPY jobs/ /opt/spark/work-dir/jobs/
ENV PYTHONPATH=/opt/spark/work-dir
USER spark