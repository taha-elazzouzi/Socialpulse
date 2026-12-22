"""
SILVER (CDC) : reconstruit l'état ACTUEL de la table `campagnes` à partir des événements Debezium.

Un événement Debezium ressemble à :
  {"before": {...}, "after": {"id":1,"nom":"...","hashtag":"ia",...}, "op":"c|u|d|r", "ts_ms": 1734...}
  op : c = création, u = mise à jour, d = suppression, r = lecture du snapshot initial.
On garde, pour chaque campagne, le DERNIER événement ; s'il s'agit d'une suppression, la campagne disparaît.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType, StructField, StructType

from socialpulse.commun import lakehouse
from socialpulse.commun.spark_session import creer_session

LIGNE = StructType([
    StructField("id", IntegerType()), StructField("nom", StringType()),
    StructField("hashtag", StringType()), StructField("langue", StringType()),
    StructField("actif", BooleanType()),
])
ENVELOPPE = StructType([
    StructField("before", LIGNE), StructField("after", LIGNE),
    StructField("op", StringType()), StructField("ts_ms", LongType()),
])


def etat_courant(bronze):
    """Événements Debezium (Bronze) -> une ligne par campagne encore existante."""
    evenements = bronze.select(F.from_json("valeur", ENVELOPPE).alias("e")).select("e.*")
    # Pour une suppression, l'identifiant est dans 'before'
    evenements = evenements.withColumn("id", F.coalesce(F.col("after.id"), F.col("before.id")))
    dernier = Window.partitionBy("id").orderBy(F.col("ts_ms").desc())
    return (
        evenements.withColumn("rang", F.row_number().over(dernier))
        .filter("rang = 1").filter(F.col("op") != "d")
        .select("after.*")
        .withColumn("hashtag", F.lower("hashtag"))
    )


def main():
    spark = creer_session("silver_campagnes")
    bronze = lakehouse.lire(spark, "bronze", "cdc_campagnes")
    if bronze.rdd.isEmpty():
        print("Aucun événement CDC pour le moment.")
        return
    courant = etat_courant(bronze)
    lakehouse.ecrire(courant, "silver", "campagnes", mode="overwrite", overwriteSchema="true")
    print(f"{courant.count()} campagnes dans Silver")
    spark.stop()


if __name__ == "__main__":
    main()
