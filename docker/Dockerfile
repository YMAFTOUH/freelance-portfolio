# syntax=docker/dockerfile:1.7
# Single Dockerfile, three stages:
#   jars    -> downloads the JVM dependencies once (S3A, Delta Lake, Postgres JDBC, OpenLineage)
#   spark   -> Spark standalone master / worker image
#   airflow -> Airflow image that also acts as the Spark driver (client deploy mode)
#
# Spark (image) and PySpark (pip, pinned by the Airflow constraints) MUST share the same version.

ARG SPARK_VERSION=3.5.4
ARG AIRFLOW_VERSION=2.10.5
ARG PYTHON_VERSION=3.10

########################################################################################
FROM curlimages/curl:8.10.1 AS jars
ARG MAVEN=https://repo1.maven.org/maven2
USER root
WORKDIR /jars
RUN set -eux; \
    for path in \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      io/delta/delta-spark_2.12/3.3.0/delta-spark_2.12-3.3.0.jar \
      io/delta/delta-storage/3.3.0/delta-storage-3.3.0.jar \
      org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
      io/openlineage/openlineage-spark_2.12/1.27.0/openlineage-spark_2.12-1.27.0.jar ; \
    do curl -fsSL --retry 5 -O "${MAVEN}/${path}"; done; \
    ls -lh /jars

########################################################################################
FROM spark:${SPARK_VERSION}-scala2.12-java17-python3-ubuntu AS spark
COPY --from=jars --chmod=644 /jars/ /opt/spark/jars/
ENV PYSPARK_PYTHON=python3
WORKDIR /opt/spark/work-dir

########################################################################################
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION} AS airflow
ARG AIRFLOW_VERSION
ARG PYTHON_VERSION

USER root
# Java is required because the Spark driver runs inside the Airflow container.
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/default-java
ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYSPARK_PYTHON=python3 \
    PYTHONDONTWRITEBYTECODE=1

USER airflow
COPY docker/requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /tmp/requirements-airflow.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# Make the JVM dependencies available to the driver (pip pyspark ships its own jars folder).
COPY --from=jars --chown=airflow:root /jars/ /tmp/extra-jars/
RUN cp /tmp/extra-jars/*.jar "$(python -c 'import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && rm -rf /tmp/extra-jars
