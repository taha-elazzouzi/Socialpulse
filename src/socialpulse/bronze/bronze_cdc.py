"""
BRONZE (CDC) : lit les événements Debezium du topic `src.public.campagnes` et les stocke bruts.

Debezium envoie un événement à chaque INSERT / UPDATE / DELETE de la table `campagnes` de
PostgreSQL. Ici on lit TOUT ce qui est arrivé depuis la dernière exécution (trigger availableNow)
puis le job s'arrête : c'est un streaming "par lots", pratique pour Airflow.
"""
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse
from socialpulse.commun.schemas import SCHEMA_BRONZE
from socialpulse.commun.spark_session import creer_session


def main():
    spark = creer_session("bronze_cdc")
    lakehouse.creer_table_vide_si_absente(spark, "bronze", "cdc_campagnes", SCHEMA_BRONZE)

    flux = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.TOPIC_CDC_CAMPAGNES)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )
    bronze = flux.select(
        F.col("value").cast("string").alias("valeur"),
        F.lit("cdc_debezium").alias("origine"),
        F.concat_ws(":", "topic", "partition", "offset").alias("detail_source"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingestion_ts"),
    )
    requete = (
        bronze.writeStream.format("delta")
        .option("checkpointLocation", config.chemin("checkpoints", "bronze_cdc"))
        .trigger(availableNow=True)
        .outputMode("append")
        .start(config.chemin("bronze", "cdc_campagnes"))
    )
    requete.awaitTermination()
    print("CDC ingéré dans Bronze.")
    spark.stop()


if __name__ == "__main__":
    main()
