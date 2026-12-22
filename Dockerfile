FROM quay.io/jupyter/pyspark-notebook:latest
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt