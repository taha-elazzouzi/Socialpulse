"""
BRONZE (couche BATCH) : ingestion incrémentale des fichiers historiques JSON Lines.

On stocke chaque ligne telle quelle (colonne `valeur`) avec l'horodatage d'ingestion et le nom
du fichier. Rien n'est modifié ni supprimé : c'est le "master dataset" immuable de Lambda.
Les fichiers déjà ingérés sont ignorés : on peut relancer le job sans créer de doublons.
"""
import os

from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse
from socialpulse.commun.schemas import SCHEMA_BRONZE
from socialpulse.commun.spark_session import creer_session


def main():
    spark = creer_session("bronze_batch")
    fichiers = sorted(f for f in os.listdir(config.HISTORIQUE_DIR) if f.endswith(".jsonl"))
    if not fichiers:
        raise SystemExit(f"Aucun fichier .jsonl dans {config.HISTORIQUE_DIR}. Lancez d'abord le générateur.")

    deja_ingeres = set()
    if lakehouse.existe(spark, "bronze", "posts_batch"):
        lignes = lakehouse.lire(spark, "bronze", "posts_batch").select("detail_source").distinct().collect()
        deja_ingeres = {r.detail_source for r in lignes}

    nouveaux = [f for f in fichiers if f not in deja_ingeres]
    print(f"{len(fichiers)} fichiers trouvés, {len(nouveaux)} nouveaux à ingérer")
    for nom in nouveaux:
        bronze = (
            spark.read.text(os.path.join(config.HISTORIQUE_DIR, nom))
            .select(
                F.col("value").alias("valeur"),
                F.lit("fichier").alias("origine"),
                F.lit(nom).alias("detail_source"),
                F.lit(None).cast("timestamp").alias("kafka_ts"),
                F.current_timestamp().alias("ingestion_ts"),
            )
        )
        lakehouse.ecrire(bronze, "bronze", "posts_batch", mode="append")
        print(f"  ingéré : {nom}")
    spark.stop()


if __name__ == "__main__":
    main()
