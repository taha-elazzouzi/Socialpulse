from pyspark.sql import functions as F

from socialpulse.commun import nettoyage


def _bronze(spark, messages):
    return spark.createDataFrame([(m,) for m in messages], "valeur string").withColumn("ingestion_ts", F.current_timestamp())


def test_masquage_et_pseudonymisation(spark):
    message = ('{"post_id":"p1","auteur_id":"did:plc:1","texte":"Salut @alice.bsky.social écrivez à a.b@mail.com '
               'ou 06 12 34 56 78 https://x.fr/abc #IA","langue":"FR","hashtags":["IA"],'
               '"cree_le":"2026-01-02T10:30:00.000Z","source":"synthetique","sentiment_label":null}')
    ligne = nettoyage.typer_et_nettoyer(nettoyage.parser_posts(_bronze(spark, [message]))).first()
    assert ligne.texte_nettoye == "Salut @utilisateur écrivez à [email] ou [tel] [url] #IA"
    assert ligne.hashtags == ["ia"]                      # minuscules, sans doublon
    assert ligne.langue == "fr"
    assert len(ligne.auteur_hash) == 64 and "did:plc" not in ligne.auteur_hash
    assert "auteur_id" not in nettoyage.typer_et_nettoyer(nettoyage.parser_posts(_bronze(spark, [message]))).columns


def test_json_invalide_donne_des_nulls(spark):
    ligne = nettoyage.typer_et_nettoyer(nettoyage.parser_posts(_bronze(spark, ["pas du json"]))).first()
    assert ligne.post_id is None and ligne.date_publication is None


def test_agregation_tendances(spark):
    faits = spark.createDataFrame(
        [("a", "h1", ["ia", "python"], "positif", 0.9), ("b", "h2", ["ia"], "negatif", -0.5)],
        "auteur_hash string, hh string, hashtags array<string>, sentiment string, score_sentiment double",
    ).withColumn("heure", F.lit("2026-01-01 10:00:00").cast("timestamp")).withColumn("langue", F.lit("fr"))
    res = {r.hashtag: r for r in nettoyage.agreger_tendances(faits).collect()}
    assert res["ia"].nb_posts == 2 and res["ia"].nb_positifs == 1 and res["ia"].nb_negatifs == 1
    assert res["python"].nb_posts == 1
