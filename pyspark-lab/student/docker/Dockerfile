# PySpark lab: image of the Docker route (the RECOMMENDED route: nothing but Docker on your laptop).
# compose.yaml (one folder up) builds it on the first `docker compose run`: about 650 MB to download (1.1 GB on
# disk), 5-10 minutes: do it at home. Then every command starts in a few seconds.
# Inside: Python 3.12 + Eclipse Temurin Java 17 + pyspark 4.3.0, pandas 2.3.3, pyarrow 26.0.1 (the versions the lab
# was verified with; same pins as the Rodez venv).
# Works on Apple Silicon (arm64) and Intel/AMD (amd64): both base images are multi-arch, nothing to change.
FROM eclipse-temurin:17-jre AS java

FROM python:3.12-slim-bookworm
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_ROOT_USER_ACTION=ignore \
    PYTHONDONTWRITEBYTECODE=1
# procps: `ps`, used by Spark's launch scripts
RUN apt-get update \
 && apt-get install -y --no-install-recommends procps \
 && rm -rf /var/lib/apt/lists/*
RUN pip install "pyspark==4.3.0" "pandas==2.3.3" "pyarrow==26.0.1"
COPY entrypoint.sh /usr/local/bin/lab-entrypoint
# a Windows checkout (Git core.autocrlf=true) turns entrypoint.sh into CRLF: "/bin/sh^M: not found" at every run;
# drop the CR here as well as in .gitattributes (zip downloads, editors) (work-257)
RUN sed -i 's/\r$//' /usr/local/bin/lab-entrypoint \
 && chmod 755 /usr/local/bin/lab-entrypoint
WORKDIR /lab
ENTRYPOINT ["/usr/local/bin/lab-entrypoint"]
CMD ["bash"]
