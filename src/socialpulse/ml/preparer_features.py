"""
GOLD / features ML : prépare la table d'entraînement à partir de Silver.

On calcule ici les variables numériques (feature engineering) et on ne garde que les posts
qui ont une étiquette de sentiment (historique annoté).
Le texte, lui, sera transformé en TF-IDF à l'intérieur du pipeline MLlib.
"""
from pyspark.sql import functions as F

from socialpulse.commun import lakehouse
from socialpulse.commun.schemas import ETIQUETTES
from socialpulse.commun.sentiment import COLONNES_NUMERIQUES, construire_features
from socialpulse.commun.spark_session import creer_session


def main():
    spark = creer_session("preparer_features")
    silver = lakehouse.lire(spark, "silver", "posts_batch").filter(F.col("sentiment_label").isin(ETIQUETTES))
    features = construire_features(silver).select(
        "post_id", "jour", "texte_nettoye", "hashtags", "nb_mots", "sentiment_label", *COLONNES_NUMERIQUES
    )
    lakehouse.ecrire(features, "gold", "features_sentiment", mode="overwrite", overwriteSchema="true")
    print(f"{features.count()} lignes dans gold/features_sentiment")
    spark.stop()


if __name__ == "__main__":
    main()
