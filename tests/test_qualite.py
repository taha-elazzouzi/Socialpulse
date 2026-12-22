from pyspark.sql import functions as F

from socialpulse.commun import nettoyage
from socialpulse.silver import qualite


def _silver(spark, messages):
    bronze = spark.createDataFrame([(m,) for m in messages], "valeur string").withColumn("ingestion_ts", F.current_timestamp())
    return nettoyage.typer_et_nettoyer(nettoyage.parser_posts(bronze))


def _msg(**champs):
    base = {"post_id": "p", "auteur_id": "u", "texte": "Un texte correct", "langue": "fr", "hashtags": [],
            "cree_le": "2026-01-02T10:00:00.000Z", "source": "synthetique", "sentiment_label": None}
    base.update(champs)
    import json
    return json.dumps(base)


def test_great_expectations_detecte_les_anomalies(spark):
    messages = [
        _msg(post_id="ok"),
        _msg(post_id="vide", texte=""),
        _msg(post_id="futur", cree_le="2099-01-01T00:00:00.000Z"),
        _msg(post_id="langue", langue="???"),
        _msg(post_id="source", source="inconnue"),
        _msg(post_id="label", sentiment_label="joyeux"),
    ]
    res = {r.post_id: r for r in qualite.ajouter_controle_qualite(_silver(spark, messages)).collect()}
    assert res["ok"].est_valide
    assert res["vide"].raison_rejet == "nb_mots_entre_1_et_600"
    assert res["futur"].raison_rejet == "date_plausible"
    assert res["langue"].raison_rejet == "langue_valide"
    assert res["source"].raison_rejet == "source_valide"
    assert res["label"].raison_rejet == "label_valide"
