"""Pipeline MLlib du sentiment : texte -> TF-IDF (mots + bigrammes) + variables numériques -> classifieur."""
from pyspark.ml import Pipeline
from pyspark.ml.feature import HashingTF, IDF, NGram, RegexTokenizer, StopWordsRemover, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from socialpulse.commun.schemas import ETIQUETTES
from socialpulse.commun.sentiment import COLONNES_NUMERIQUES, SEPARATEUR_MOTS

# Mots que l'on NE retire PAS des mots vides : ils portent le sentiment ("pas satisfait", "très nul").
MOTS_A_GARDER = {"pas", "ne", "non", "jamais", "plus", "très", "bien", "mal", "sans", "aucun", "rien"}


def mots_vides_francais() -> list:
    return [m for m in StopWordsRemover.loadDefaultStopWords("french") if m not in MOTS_A_GARDER]


def ajouter_label(df: DataFrame) -> DataFrame:
    """Transforme 'negatif'/'neutre'/'positif' en 0.0/1.0/2.0 et retire les lignes sans étiquette."""
    mapping = F.create_map(*[x for i, e in enumerate(ETIQUETTES) for x in (F.lit(e), F.lit(float(i)))])
    return df.filter(F.col("sentiment_label").isin(ETIQUETTES)).withColumn("label", mapping[F.col("sentiment_label")])


def construire_pipeline(classifieur, nb_features: int = 8192) -> Pipeline:
    etapes = [
        RegexTokenizer(inputCol="texte_nettoye", outputCol="tokens", pattern=SEPARATEUR_MOTS, gaps=True),
        StopWordsRemover(inputCol="tokens", outputCol="mots", stopWords=mots_vides_francais()),
        NGram(n=2, inputCol="mots", outputCol="bigrammes"),
        HashingTF(inputCol="mots", outputCol="tf_mots", numFeatures=nb_features),
        HashingTF(inputCol="bigrammes", outputCol="tf_bigrammes", numFeatures=nb_features),
        IDF(inputCol="tf_mots", outputCol="tfidf_mots", minDocFreq=3),
        IDF(inputCol="tf_bigrammes", outputCol="tfidf_bigrammes", minDocFreq=3),
        VectorAssembler(
            inputCols=["tfidf_mots", "tfidf_bigrammes"] + COLONNES_NUMERIQUES,
            outputCol="features", handleInvalid="keep",
        ),
        classifieur,
    ]
    return Pipeline(stages=etapes)
