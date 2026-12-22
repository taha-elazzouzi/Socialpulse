FROM apache/airflow:2.9.3-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
USER airflow
# Environnement Python SÉPARÉ pour Spark/Great Expectations/MLflow : évite tout conflit de versions avec Airflow
COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN python -m venv /home/airflow/venv-spark && /home/airflow/venv-spark/bin/pip install --no-cache-dir -r /tmp/requirements-spark.txt
USER root
RUN JARS="$(/home/airflow/venv-spark/bin/python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')" \
 && M=https://repo1.maven.org/maven2 && cd "$JARS" \
 && curl -fsSLO $M/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
 && curl -fsSLO $M/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
 && curl -fsSLO $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSLO $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSLO $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && curl -fsSLO $M/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar
USER airflow
ENV JAVA_HOME=/opt/java
