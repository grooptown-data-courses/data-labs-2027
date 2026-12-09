# ISEP S13 Spark lab: image of the Docker FALLBACK route (compose.yaml builds it on the first `docker compose run`).
# Same pieces as the venv route of LAB.md Part 0, which is the verified one: Python 3.12 + Temurin Java 17 +
# requirements.txt (pyspark 4.3.0, pandas 2.3.3, pyarrow 26.0.1).
# Why not the official apache/spark:4.3.0-...-python3-ubuntu image: it is Ubuntu 22.04 with Python 3.10, below the
# Python 3.11 that pyspark 4.3.0 declares, and pandas 2.3.3 / pyarrow 26.0.1 cannot be installed on 3.10, so the
# pandas UDF of Q6 fails there (fix-312, 2026-12-04).
# Teacher note: written 2026-12-04; built and run 2026-12-07 (work-146, arm64): tools/verify.sh ALL IDENTICAL inside it,
# and the compose route below gave check_env READY, both job days, check_part2 32 / 32. See the teacher README.
FROM eclipse-temurin:17-jre AS java

FROM python:3.12-slim-bookworm
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
# procps: `ps`, used by Spark's shell scripts; libnss-wrapper: lets tools/lab_entrypoint.sh name a Linux LAB_USER uid
RUN apt-get update \
 && apt-get install -y --no-install-recommends procps libnss-wrapper \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 185 spark \
 && useradd --system --uid 185 --gid spark --home-dir /tmp --shell /bin/bash spark
COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt && rm /tmp/requirements.txt
USER spark
WORKDIR /lab
