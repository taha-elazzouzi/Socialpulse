"""Teste le CDC (événements Debezium) et la couche de service (réconciliation, émergence, campagnes)
avec un lakehouse parquet de test (voir fake_lakehouse.py)."""
import json

import pytest
from pyspark.sql import functions as F

import fake_lakehouse
from socialpulse import config
from socialpulse.commun import lakehouse
from socialpulse.gold import gold_service
from socialpulse.silver.silver_campagnes import etat_courant


@pytest.fixture()
def lakehouse_test(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "LAKEHOUSE", str(tmp_path))
    originales = {n: getattr(lakehouse, n) for n in ("existe", "lire", "lire_ou_vide", "ecrire", "exporter_postgres",
                                                       "creer_table_vide_si_absente")}
    fake_lakehouse.installer()
    yield
    for nom, fonction in originales.items():
        setattr(lakehouse, nom, fonction)


def _evt(op, ts, avant=None, apres=None):
    return json.dumps({"before": avant, "after": apres, "op": op, "ts_ms": ts})


def test_etat_courant_debezium(spark):
    c = lambda i, nom, actif=True: {"id": i, "nom": nom, "hashtag": "IA", "langue": "fr", "actif": actif}
    evenements = [
        _evt("r", 1, None, c(1, "A")), _evt("r", 1, None, c(2, "B")), _evt("r", 1, None, c(3, "C")),
        _evt("u", 2, c(1, "A"), c(1, "A modifiée")),       # mise à jour : on garde la dernière version
        _evt("d", 3, c(2, "B"), None),                      # suppression : la campagne disparaît
    ]
    bronze = spark.createDataFrame([(e,) for e in evenements], "valeur string")
    res = {r.id: r.nom for r in etat_courant(bronze).collect()}
    assert res == {1: "A modifiée", 3: "C"}


def test_reconciliation_emergence_campagnes(spark, lakehouse_test):
    ts = lambda h: f"2026-01-0{1 + h // 24} {h % 24:02d}:00:00"
    schema_t = gold_service.SCHEMA_TENDANCES
    # Batch : 5 jours d'historique, "ia" représente 10 % des posts ; vitesse : "ia" explose (50 %)
    batch = [("ia", "fr", ts(h), 10, 5, 3, 2, 0.1, 5) for h in range(48)] + [("autre", "fr", ts(h), 90, 40, 30, 20, 0.0, 9) for h in range(48)]
    vitesse = [("ia", "fr", ts(h), 50, 30, 10, 10, 0.4, 20) for h in range(48, 51)] + [("autre", "fr", ts(h), 50, 20, 15, 15, 0.0, 9) for h in range(48, 51)]
    for nom, lignes in (("tendances_batch", batch), ("tendances_speed", vitesse)):
        df = spark.createDataFrame(lignes, "hashtag string, langue string, h string, nb_posts long, nb_positifs long, nb_negatifs long, nb_neutres long, score_sentiment_moyen double, nb_auteurs long")
        lakehouse.ecrire(df.select("hashtag", "langue", F.col("h").cast("timestamp").alias("heure"), "nb_posts", "nb_positifs",
                                   "nb_negatifs", "nb_neutres", "score_sentiment_moyen", "nb_auteurs"), "gold", nom)
    for nom, lignes in (("volumes_batch", [(ts(h), "fr", 100) for h in range(48)]), ("volumes_speed", [(ts(h), "fr", 100) for h in range(48, 51)])):
        lakehouse.ecrire(spark.createDataFrame(lignes, "h string, langue string, nb_posts long")
                         .select(F.col("h").cast("timestamp").alias("heure"), "langue", "nb_posts"), "gold", nom)

    gold_service.reconciliation(spark)
    unifie = lakehouse.lire(spark, "gold", "tendances_unifiees")
    assert unifie.count() == 2 * 51                        # 48 heures batch + 3 heures vitesse, 2 hashtags

    gold_service.emergence(spark)
    statuts = {r.hashtag: r.statut for r in lakehouse.lire(spark, "gold", "emergence").collect()}
    assert statuts["ia"] == "emergent" and statuts["autre"] != "emergent"

    # Campagnes : une campagne active sur #ia (toutes langues)
    lakehouse.ecrire(spark.createDataFrame([(1, "Campagne IA", "ia", "tous", True), (2, "Inactive", "autre", "fr", False)],
                                           "id int, nom string, hashtag string, langue string, actif boolean"), "silver", "campagnes")
    gold_service.campagnes(spark)
    mentions = lakehouse.lire(spark, "gold", "mentions_campagnes").collect()
    assert {m.campagne for m in mentions} == {"Campagne IA"}
