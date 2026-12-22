"""Schémas des tables du lakehouse (écrits en DDL Spark pour rester lisibles)."""
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# Message JSON publié dans Kafka (topic posts_raw) et présent dans les fichiers historiques.
SCHEMA_POST_BRUT = StructType([
    StructField("post_id", StringType()),
    StructField("auteur_id", StringType()),
    StructField("texte", StringType()),
    StructField("langue", StringType()),
    StructField("hashtags", ArrayType(StringType())),
    StructField("cree_le", StringType()),
    StructField("source", StringType()),
    StructField("sentiment_label", StringType()),   # renseigné seulement dans l'historique
])

# ---- BRONZE : donnée brute telle que reçue + traçabilité
SCHEMA_BRONZE = (
    "valeur string, origine string, detail_source string, "
    "kafka_ts timestamp, ingestion_ts timestamp"
)

# ---- SILVER : donnée nettoyée, typée, pseudonymisée
SCHEMA_SILVER = (
    "post_id string, auteur_hash string, texte_nettoye string, langue string, "
    "hashtags array<string>, date_publication timestamp, heure timestamp, jour date, "
    "source string, sentiment_label string, nb_mots int, ingestion_ts timestamp"
)
SCHEMA_QUARANTAINE = SCHEMA_SILVER + ", origine string, raison_rejet string, rejete_le timestamp"

# ---- GOLD
SCHEMA_FAITS = (
    "post_id string, auteur_hash string, langue string, hashtags array<string>, "
    "date_publication timestamp, heure timestamp, jour date, source string, "
    "sentiment_label string, nb_mots int, sentiment string, score_sentiment double"
)
SCHEMA_TENDANCES = (
    "hashtag string, langue string, heure timestamp, nb_posts long, nb_positifs long, "
    "nb_negatifs long, nb_neutres long, score_sentiment_moyen double, nb_auteurs long"
)
SCHEMA_VOLUMES = "heure timestamp, langue string, nb_posts long"

# Table du catalogue CDC (campagnes marketing suivies)
SCHEMA_CAMPAGNES = "id int, nom string, hashtag string, langue string, actif boolean"

ETIQUETTES = ["negatif", "neutre", "positif"]   # l'indice = la classe numérique du modèle
