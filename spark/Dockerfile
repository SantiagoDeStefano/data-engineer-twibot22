FROM apache/spark:3.5.3-python3
USER root
RUN pip install --no-cache-dir delta-spark==3.2.1
COPY bronze_to_silver.py /opt/spark/work-dir/
USER spark