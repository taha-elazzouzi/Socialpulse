"""
GOLD (couche BATCH) : table de faits scorée + dimension temps + agrégats horaires.

  gold/faits_posts       un post = une ligne, avec le sentiment prédit (modèle champion MLlib)
  gold/dim_temps         dimension calendrier (jour, mois, semaine, week-end)
  gold/tendances_batch   hashtags par heure et par langue (calculés sur tout l'historique)
  gold/volumes_batch     nombre total de posts par heure et par langue

Les agrégats utilisent les MÊMES fonctions que la couche vitesse (commun/nettoyage.py).
"""
from pyspark.sql import functions as F

from socialpulse.commun import lakehouse, nettoyage
from socialpulse.commun.sentiment import ajouter_sentiment, charger_modele_sentiment
from socialpulse.commun.spark_session import creer_session

COLONNES_FAITS = [
    "post_id", "auteur_hash", "langue", "hashtags", "date_publication", "heure", "jour", "source",
    "sentiment_label", "nb_mots", "sentiment", "score_sentiment",
]


def main():
    spark = creer_session("gold_batch")
    silver = lakehouse.lire(spark, "silver", "posts_batch")

    modele = charger_modele_sentiment(spark)
    print("Sentiment calculé avec :", "le modèle MLlib champion" if modele else "le lexique de repli (pas encore de modèle)")
    faits = ajouter_sentiment(silver, modele).select(*COLONNES_FAITS)
    lakehouse.ecrire(faits, "gold", "faits_posts", mode="overwrite", overwriteSchema="true")
    faits = lakehouse.lire(spark, "gold", "faits_posts")          # on relit ce qui est écrit

    dim_temps = (
        faits.select("jour").distinct()
        .withColumn("annee", F.year("jour")).withColumn("mois", F.month("jour"))
        .withColumn("semaine", F.weekofyear("jour")).withColumn("jour_semaine", F.dayofweek("jour"))
        .withColumn("est_weekend", F.dayofweek("jour").isin(1, 7))
    )
    lakehouse.ecrire(dim_temps, "gold", "dim_temps", mode="overwrite", overwriteSchema="true")
    lakehouse.ecrire(nettoyage.agreger_tendances(faits), "gold", "tendances_batch", mode="overwrite", overwriteSchema="true")
    lakehouse.ecrire(nettoyage.agreger_volumes(faits), "gold", "volumes_batch", mode="overwrite", overwriteSchema="true")
    print(f"Gold batch écrit : {faits.count()} faits")
    spark.stop()


if __name__ == "__main__":
    main()
