"""
Application du sentiment sur un DataFrame :
  - avec le modèle MLlib "champion" s'il existe ;
  - sinon avec un petit lexique (repli utile avant le premier entraînement).
"""
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun.schemas import ETIQUETTES

MOTS_POSITIFS = ["adore", "génial", "excellent", "excellente", "ravi", "bravo", "magnifique", "super",
                 "satisfait", "bonheur", "réussite", "parfait", "merci", "great", "love", "amazing",
                 "happy", "perfect"]
MOTS_NEGATIFS = ["déception", "nul", "colère", "honteux", "inadmissible", "désastre", "décevant",
                 "ennuyeux", "déteste", "horrible", "catastrophe", "terrible", "awful", "hate", "bad"]
MOTS_NEGATION = ["pas", "jamais", "aucun", "aucune", "rien", "plus", "non", "not", "never"]

# Même découpage en mots que dans le pipeline ML : on garde les lettres accentuées.
SEPARATEUR_MOTS = r"[^\p{L}]+"

COLONNES_NUMERIQUES = [
    "nb_mots_num", "longueur_texte", "nb_hashtags", "nb_exclamations",
    "nb_interrogations", "ratio_majuscules", "nb_negations",
]


def construire_features(df: DataFrame) -> DataFrame:
    """FEATURE ENGINEERING : variables numériques calculées à partir du texte.
    (Le texte lui-même est transformé en TF-IDF dans le pipeline MLlib.)"""
    texte = F.col("texte_nettoye")
    mots = F.split(F.lower(texte), SEPARATEUR_MOTS)
    return (
        df.withColumn("longueur_texte", F.length(texte).cast("double"))
        .withColumn("nb_hashtags", F.size("hashtags").cast("double"))
        .withColumn("nb_exclamations", (F.length(texte) - F.length(F.regexp_replace(texte, "!", ""))).cast("double"))
        .withColumn("nb_interrogations", (F.length(texte) - F.length(F.regexp_replace(texte, r"\?", ""))).cast("double"))
        .withColumn(
            "ratio_majuscules",
            F.length(F.regexp_replace(texte, r"[^A-ZÀ-Ý]", "")) / F.greatest(F.length(texte), F.lit(1)),
        )
        .withColumn("nb_negations", F.size(F.array_intersect(mots, F.array(*[F.lit(m) for m in MOTS_NEGATION]))).cast("double"))
        .withColumn("nb_mots_num", F.col("nb_mots").cast("double"))
    )


def charger_modele_sentiment(spark: SparkSession):
    """Renvoie le modèle champion ou None s'il n'a pas encore été entraîné."""
    chemin = config.chemin("modeles", "sentiment_champion")
    try:
        return PipelineModel.load(chemin)
    except Exception:
        return None


def _sentiment_lexique(df: DataFrame) -> DataFrame:
    mots = F.split(F.lower("texte_nettoye"), SEPARATEUR_MOTS)
    nb_pos = F.size(F.array_intersect(mots, F.array(*[F.lit(m) for m in MOTS_POSITIFS])))
    nb_neg = F.size(F.array_intersect(mots, F.array(*[F.lit(m) for m in MOTS_NEGATIFS])))
    score = (nb_pos - nb_neg) / (nb_pos + nb_neg + 1)
    return df.withColumn("score_sentiment", score.cast("double")).withColumn(
        "sentiment",
        F.when(F.col("score_sentiment") > 0, "positif").when(F.col("score_sentiment") < 0, "negatif").otherwise("neutre"),
    )


def ajouter_sentiment(df: DataFrame, modele) -> DataFrame:
    """Ajoute 'sentiment' (texte) et 'score_sentiment' (de -1 à +1 = P(positif) - P(négatif)).
    df doit contenir texte_nettoye, hashtags et nb_mots."""
    if modele is None:
        return _sentiment_lexique(df)
    predictions = modele.transform(construire_features(df))
    proba = vector_to_array(F.col("probability"))
    etiquettes = F.array(*[F.lit(e) for e in ETIQUETTES])
    return predictions.select(
        *df.columns,
        F.element_at(etiquettes, F.col("prediction").cast("int") + 1).alias("sentiment"),
        (proba[2] - proba[0]).alias("score_sentiment"),
    )
