ARG AIRFLOW_VERSION=3.3.0
FROM apache/airflow:${AIRFLOW_VERSION}

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

COPY requirements.txt /tmp/ecommerce_requirements.txt
RUN pip install --no-cache-dir -r /tmp/ecommerce_requirements.txt

# Pre-fetch the Delta Lake jars into the image (~/.ivy2) so DAG runs don't
# download them from Maven on first use.
RUN python -c "from pyspark.sql import SparkSession; from delta import configure_spark_with_delta_pip; \
configure_spark_with_delta_pip(SparkSession.builder.master('local[1]')).getOrCreate().stop()"
