import random

from pyspark.ml.classification import LogisticRegression

from socialpulse.commun import nettoyage, sentiment
from socialpulse.commun.sentiment import ajouter_sentiment, construire_features
from socialpulse.ml.pipeline_sentiment import ajouter_label, construire_pipeline


def _donnees(spark, n=300):
    rng = random.Random(0)
    positifs, negatifs = ["super génial", "j'adore", "excellent résultat"], ["nul horrible", "je déteste", "pas satisfait désastre"]
    lignes = []
    for i in range(n):
        etiquette = rng.choice(["positif", "negatif"])
        texte = rng.choice(positifs if etiquette == "positif" else negatifs) + f" sujet{i % 5}"
        lignes.append((texte, ["ia"], len(texte.split()), etiquette))
    return spark.createDataFrame(lignes, "texte_nettoye string, hashtags array<string>, nb_mots int, sentiment_label string")


def test_pipeline_sentiment_apprend_et_s_applique(spark):
    donnees = _donnees(spark)
    modele = construire_pipeline(LogisticRegression(maxIter=10, family="multinomial"), nb_features=256).fit(
        ajouter_label(construire_features(donnees)))
    res = ajouter_sentiment(donnees.limit(20), modele)
    assert {"sentiment", "score_sentiment"} <= set(res.columns)
    assert set(donnees.columns) <= set(res.columns) and "tokens" not in res.columns   # pas de colonnes techniques
    ok = res.filter("sentiment = sentiment_label").count()
    assert ok >= 15


def test_lexique_de_repli(spark):
    df = spark.createDataFrame([("c'est génial et super", ["ia"], 4), ("quelle catastrophe horrible", [], 3)],
                               "texte_nettoye string, hashtags array<string>, nb_mots int")
    res = {r.texte_nettoye: r.sentiment for r in ajouter_sentiment(df, None).collect()}
    assert res["c'est génial et super"] == "positif" and res["quelle catastrophe horrible"] == "negatif"
