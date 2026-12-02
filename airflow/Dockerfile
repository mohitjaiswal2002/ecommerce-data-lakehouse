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

# Pre-fetch the Delta Lake jars into the image's Ivy cache so DAG runs don't
# download them from Maven on first use. Uses the project's get_spark(), so the
# jars PySpark already ships are excluded here too, and fails the build if the
# runtime jars didn't land where get_spark() looks for them at run time.
COPY utils/spark_session.py /tmp/prefetch/spark_session.py
RUN cd /tmp/prefetch \
    && python -c "from spark_session import get_spark, cached_delta_jars; \
get_spark('prefetch-delta-jars', 'local[1]').stop(); \
jars = cached_delta_jars(); assert jars, 'Delta runtime jars missing from Ivy cache'; \
print('\n'.join(jars))"
