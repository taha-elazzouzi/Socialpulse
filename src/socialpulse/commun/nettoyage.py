"""
LOGIQUE MÉTIER PARTAGÉE (batch ET streaming).

Risque principal de l'architecture Lambda : écrire deux fois la même logique
(une fois pour le batch, une fois pour le temps réel) et obtenir des résultats
différents. Ici, la couche batch ET la couche vitesse appellent exactement
les mêmes fonctions : parser, nettoyer, pseudonymiser, agréger.
"""
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun.schemas import SCHEMA_POST_BRUT

# Expressions régulières des données personnelles à masquer dans le texte.
# L'ordre d'application compte : e-mail avant mention (sinon "@domaine.fr" serait vu comme mention).
REGEX_EMAIL = r"[\w\.\-]+@[\w\-]+(\.[\w\-]+)+"
REGEX_URL = r"https?://\S+"
REGEX_MENTION = r"@[\w\.\-]+"
REGEX_TEL_FR = r"(\+33|0)[1-9]([\s\.\-]?\d{2}){4}"
REGEX_HASHTAG = r"#([\p{L}\p{N}_]+)"

COLONNES_SILVER = [
    "post_id", "auteur_hash", "texte_nettoye", "langue", "hashtags", "date_publication",
    "heure", "jour", "source", "sentiment_label", "nb_mots", "ingestion_ts",
]


def pseudonymiser(colonne_id: Column) -> Column:
    """Hash SHA-256 salé : on ne peut plus remonter à l'auteur sans le sel,
    mais le même auteur donne toujours le même hash (utile pour compter les auteurs distincts)."""
    return F.sha2(F.concat(F.lit(config.RGPD_SEL), colonne_id), 256)


def masquer_pii(colonne_texte: Column) -> Column:
    """Remplace e-mails, URL, mentions et téléphones par des jetons neutres."""
    texte = F.regexp_replace(colonne_texte, REGEX_EMAIL, "[email]")
    texte = F.regexp_replace(texte, REGEX_URL, "[url]")
    texte = F.regexp_replace(texte, REGEX_MENTION, "@utilisateur")
    texte = F.regexp_replace(texte, REGEX_TEL_FR, "[tel]")
    return texte


def parser_posts(bronze: DataFrame) -> DataFrame:
    """Bronze (JSON brut) -> colonnes. Un JSON invalide donne des colonnes nulles
    (elles seront mises en quarantaine par le contrôle qualité)."""
    return (
        bronze.select(F.from_json("valeur", SCHEMA_POST_BRUT).alias("p"), "ingestion_ts")
        .select("p.*", "ingestion_ts")
    )


def typer_et_nettoyer(df: DataFrame) -> DataFrame:
    """Typage + nettoyage + pseudonymisation : le coeur de la couche Silver."""
    texte = F.trim(F.regexp_replace(masquer_pii(F.col("texte")), r"\s+", " "))

    # Hashtags : ceux fournis par la source + ceux trouvés dans le texte, en minuscules, sans doublon
    hashtags_texte = F.regexp_extract_all(F.col("texte"), F.lit(REGEX_HASHTAG), 1)
    tous = F.array_union(F.coalesce(F.col("hashtags"), F.array().cast("array<string>")), hashtags_texte)
    tous = F.transform(tous, lambda h: F.lower(F.regexp_replace(h, "^#", "")))
    hashtags = F.array_distinct(F.filter(tous, lambda h: F.length(h) > 0))

    return (
        df.withColumn("date_publication", F.to_timestamp("cree_le"))
        .withColumn("texte_nettoye", texte)
        .withColumn("hashtags", hashtags)
        .withColumn("auteur_hash", pseudonymiser(F.col("auteur_id")))
        .withColumn("langue", F.lower(F.coalesce(F.col("langue"), F.lit("inconnue"))))
        .withColumn(
            "nb_mots",
            F.when(F.length("texte_nettoye") == 0, F.lit(0)).otherwise(F.size(F.split("texte_nettoye", r"\s+"))),
        )
        .withColumn("heure", F.date_trunc("hour", "date_publication"))
        .withColumn("jour", F.to_date("date_publication"))
        .select(*COLONNES_SILVER)   # on supprime auteur_id et texte brut : plus de donnée directement identifiante
    )


# ---------------------------------------------------------------- Agrégations Gold
def agreger_tendances(faits: DataFrame) -> DataFrame:
    """Un hashtag par ligne, agrégé par heure et par langue. Utilisé par le batch ET la vitesse."""
    par_hashtag = faits.select(
        "heure", "langue", "sentiment", "score_sentiment", "auteur_hash",
        F.explode("hashtags").alias("hashtag"),
    )
    return par_hashtag.groupBy("hashtag", "langue", "heure").agg(
        F.count("*").alias("nb_posts"),
        F.sum((F.col("sentiment") == "positif").cast("long")).alias("nb_positifs"),
        F.sum((F.col("sentiment") == "negatif").cast("long")).alias("nb_negatifs"),
        F.sum((F.col("sentiment") == "neutre").cast("long")).alias("nb_neutres"),
        F.round(F.avg("score_sentiment"), 4).alias("score_sentiment_moyen"),
        F.countDistinct("auteur_hash").alias("nb_auteurs"),
    )


def agreger_volumes(faits: DataFrame) -> DataFrame:
    """Nombre total de posts par heure et par langue (sert de dénominateur pour la part de voix)."""
    return faits.groupBy("heure", "langue").agg(F.count("*").alias("nb_posts"))
