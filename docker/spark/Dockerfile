# Image utilisée par : couche vitesse (streaming) et jobs batch lancés à la main.
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

COPY docker/spark/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt

# Jars ajoutés UNE FOIS à l'image : Delta Lake, connecteur Kafka, pilote JDBC PostgreSQL.
# (pas de téléchargement au démarrage -> les jobs démarrent vite et sans internet)
RUN JARS="$(python -c 'import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),"jars"))')" \
 && M=https://repo1.maven.org/maven2 && cd "$JARS" \
 && curl -fsSLO $M/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar \
 && curl -fsSLO $M/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar \
 && curl -fsSLO $M/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSLO $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar \
 && curl -fsSLO $M/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
 && curl -fsSLO $M/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar
RUN useradd --uid 50000 --gid 0 --no-create-home --home-dir /tmp spark
# Le code est monté en volume (./src) ; PYTHONPATH permet aussi aux workers Python de Spark de l'importer
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 GX_ANALYTICS_ENABLED=false
WORKDIR /app
