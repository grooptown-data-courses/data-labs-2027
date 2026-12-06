# Lab image: Java 21 + Python 3.12 + PySpark 4.1 + Iceberg Spark runtime + PyIceberg + DuckDB.
# Everything the students run lives in this container, so their laptop only needs Docker.
FROM eclipse-temurin:21.0.13_9-jre-noble

ARG ICEBERG_VERSION=1.12.0
ARG SPARK_SCALA=4.1_2.13

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv curl ca-certificates tree \
 && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}" \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Iceberg runtime for Spark + the AWS bundle (S3FileIO). Downloaded at build time so that
# the lab works offline once the image is built.
RUN mkdir -p /opt/jars \
 && curl -fsSL -o /opt/jars/iceberg-spark-runtime.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_SCALA}-${ICEBERG_VERSION}.jar \
 && curl -fsSL -o /opt/jars/iceberg-aws-bundle.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# DuckDB extensions are fetched once at build time (offline afterwards).
RUN python -c "import duckdb; c=duckdb.connect(); [c.install_extension(e) for e in ('httpfs','iceberg','avro')]"

WORKDIR /lab/work
CMD ["sleep", "infinity"]
