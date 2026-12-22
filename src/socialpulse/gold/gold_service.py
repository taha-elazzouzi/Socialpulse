"""
GOLD / COUCHE DE SERVICE de Lambda : fusionne le chemin BATCH et le chemin VITESSE.

Étapes (chacune peut être lancée seule avec --etape) :
  reconciliation  fusionne batch + vitesse -> tendances_unifiees, volumes_unifies
  cube            cube analytique Spark SQL sur tous les posts (batch + temps réel)
  emergence       détection des sujets émergents
  campagnes       mentions des campagnes suivies (données CDC) par jour
  export          copie des tables Gold vers PostgreSQL (lues par Superset et Grafana)
  tout            toutes les étapes dans l'ordre (c'est ce que fait le DAG "rafraîchissement")
"""
import argparse
import os
from datetime import datetime, timezone

from pyspark.sql import functions as F

from socialpulse.commun import lakehouse
from socialpulse.commun.schemas import SCHEMA_CAMPAGNES, SCHEMA_FAITS, SCHEMA_TENDANCES, SCHEMA_VOLUMES
from socialpulse.commun.spark_session import creer_session

DOSSIER_REQUETES = os.path.join(os.path.dirname(__file__), "requetes")
FENETRE_RECENTE_H = 3          # fenêtre "maintenant" : les 3 dernières heures
FENETRE_REFERENCE_J = 7        # fenêtre de comparaison : les 7 jours d'avant
MIN_POSTS_EMERGENCE = int(os.getenv("MIN_POSTS_EMERGENCE", "5"))
SEUIL_RATIO_EMERGENCE = float(os.getenv("SEUIL_RATIO_EMERGENCE", "2.0"))


def _coupure(spark):
    """Dernière heure entièrement traitée par le batch. Après cette heure, seule la vitesse a des données."""
    return lakehouse.lire(spark, "gold", "volumes_batch").agg(F.max("heure")).first()[0]


# ------------------------------------------------------------------ 1. Réconciliation
def reconciliation(spark):
    tend_b = lakehouse.lire(spark, "gold", "tendances_batch")
    vol_b = lakehouse.lire(spark, "gold", "volumes_batch")
    tend_s = lakehouse.lire_ou_vide(spark, "gold", "tendances_speed", SCHEMA_TENDANCES)
    vol_s = lakehouse.lire_ou_vide(spark, "gold", "volumes_speed", SCHEMA_VOLUMES)
    coupure = _coupure(spark)

    # Règle : le batch fait foi jusqu'à la coupure ; la vitesse comble ce qui vient après.
    if coupure is None:
        tend_u, vol_u = tend_s, vol_s
    else:
        tend_u = tend_b.unionByName(tend_s.filter(F.col("heure") > F.lit(coupure)))
        vol_u = vol_b.unionByName(vol_s.filter(F.col("heure") > F.lit(coupure)))
    lakehouse.ecrire(tend_u, "gold", "tendances_unifiees", mode="overwrite", overwriteSchema="true")
    lakehouse.ecrire(vol_u, "gold", "volumes_unifies", mode="overwrite", overwriteSchema="true")

    # Contrôle de cohérence : sur les heures vues par les DEUX chemins, les volumes doivent coïncider
    commun = (
        vol_b.alias("b").join(vol_s.alias("s"), ["heure", "langue"])
        .select((F.abs(F.col("b.nb_posts") - F.col("s.nb_posts")) / F.col("b.nb_posts")).alias("ecart"))
    )
    stats = commun.agg(F.count("*").alias("n"), F.avg("ecart").alias("moyenne")).first()
    controle = spark.createDataFrame(
        [(datetime.now(timezone.utc).replace(tzinfo=None), coupure, int(stats["n"]), float(stats["moyenne"] or 0.0))],
        "horodatage timestamp, coupure_batch timestamp, nb_heures_communes long, ecart_relatif_moyen double",
    )
    lakehouse.ecrire(controle, "gold", "reconciliation_controle", mode="append")
    print(f"Réconciliation : coupure batch = {coupure} | heures communes = {stats['n']}")


# ----------------------------------------------------------------------- 2. Cube
def cube(spark):
    faits_b = lakehouse.lire(spark, "gold", "faits_posts")
    faits_s = lakehouse.lire_ou_vide(spark, "gold", "faits_posts_speed", SCHEMA_FAITS)
    coupure = _coupure(spark)
    faits = faits_b if coupure is None else faits_b.unionByName(faits_s.filter(F.col("heure") > F.lit(coupure)))
    faits.createOrReplaceTempView("faits_unifies")
    with open(os.path.join(DOSSIER_REQUETES, "cube_activite.sql"), encoding="utf-8") as f:
        resultat = spark.sql(f.read())
    lakehouse.ecrire(resultat, "gold", "cube_activite", mode="overwrite", overwriteSchema="true")
    print(f"Cube analytique : {resultat.count()} cellules")


# ------------------------------------------------------------------ 3. Émergence
def emergence(spark):
    """Score d'émergence = évolution de la PART DE VOIX d'un hashtag.
       part = posts du hashtag / posts totaux sur la même période.
       ratio = part (3 dernières heures) / part (7 jours précédents).
       Comparer des parts (et non des volumes) rend le calcul indépendant du débit des sources."""
    tend = lakehouse.lire(spark, "gold", "tendances_unifiees")
    vol = lakehouse.lire(spark, "gold", "volumes_unifies")
    fin = vol.agg(F.max("heure")).first()[0]
    if fin is None:
        print("Pas de données pour calculer l'émergence.")
        return
    debut_recent = F.lit(fin) - F.expr(f"INTERVAL {FENETRE_RECENTE_H - 1} HOURS")
    debut_ref = debut_recent - F.expr(f"INTERVAL {FENETRE_REFERENCE_J} DAYS")

    def total(condition):
        return vol.filter(condition).agg(F.coalesce(F.sum("nb_posts"), F.lit(0))).first()[0]

    en_recent = F.col("heure") >= debut_recent
    en_reference = (F.col("heure") < debut_recent) & (F.col("heure") >= debut_ref)
    tot_recent, tot_ref = total(en_recent), total(en_reference)

    recent = tend.filter(en_recent).groupBy("hashtag").agg(
        F.sum("nb_posts").alias("nb_recent"),
        F.round(F.sum(F.col("score_sentiment_moyen") * F.col("nb_posts")) / F.sum("nb_posts"), 4).alias("score_sentiment_moyen"),
    )
    reference = tend.filter(en_reference).groupBy("hashtag").agg(F.sum("nb_posts").alias("nb_reference"))

    part_recent = F.col("nb_recent") / F.lit(max(tot_recent, 1))
    part_ref = (F.coalesce(F.col("nb_reference"), F.lit(0)) + 1) / F.lit(tot_ref + 1)      # +1 : lissage (hashtag nouveau)
    resultat = (
        recent.join(reference, "hashtag", "left")
        .withColumn("nb_reference", F.coalesce("nb_reference", F.lit(0)))
        .withColumn("part_recent", F.round(part_recent, 5))
        .withColumn("part_reference", F.round(part_ref, 5))
        .withColumn("ratio", part_recent / part_ref)
        .withColumn("taux_croissance", F.round(F.col("ratio") - 1, 3))
        .withColumn("score_emergence", F.round(F.col("ratio") * F.log1p("nb_recent"), 3))
        .withColumn(
            "statut",
            F.when((F.col("nb_recent") >= MIN_POSTS_EMERGENCE) & (F.col("ratio") >= SEUIL_RATIO_EMERGENCE), "emergent")
            .when(F.col("ratio") <= 1 / SEUIL_RATIO_EMERGENCE, "en_declin").otherwise("stable"),
        )
        .withColumn("fenetre_fin", F.lit(fin))
        .withColumn("calcule_le", F.current_timestamp())
        .drop("ratio")
    )
    lakehouse.ecrire(resultat, "gold", "emergence", mode="overwrite", overwriteSchema="true")
    print("Hashtags émergents :", [r.hashtag for r in resultat.filter("statut = 'emergent'").collect()])


# ------------------------------------------------------------------- 4. Campagnes
def campagnes(spark):
    """Croise les tendances avec les campagnes marketing venues du CDC (table PostgreSQL via Debezium)."""
    if not lakehouse.existe(spark, "silver", "campagnes"):
        print("Pas de campagnes (CDC) pour le moment : étape ignorée.")
        return
    camp = lakehouse.lire(spark, "silver", "campagnes").filter("actif = true")
    tend = lakehouse.lire(spark, "gold", "tendances_unifiees")
    jointure = tend.alias("t").join(
        camp.alias("c"),
        (F.col("t.hashtag") == F.col("c.hashtag"))
        & (F.col("c.langue").isNull() | (F.col("c.langue") == "tous") | (F.col("c.langue") == F.col("t.langue"))),
    )
    resultat = jointure.groupBy(F.col("c.id").alias("campagne_id"), F.col("c.nom").alias("campagne"),
                                F.col("c.hashtag").alias("hashtag"), F.to_date("t.heure").alias("jour")).agg(
        F.sum("t.nb_posts").alias("nb_posts"),
        F.round(F.sum(F.col("t.score_sentiment_moyen") * F.col("t.nb_posts")) / F.sum("t.nb_posts"), 4).alias("score_sentiment_moyen"),
    )
    lakehouse.ecrire(resultat, "gold", "mentions_campagnes", mode="overwrite", overwriteSchema="true")
    print(f"Mentions de campagnes : {resultat.count()} lignes")


# --------------------------------------------------------------------- 5. Export
TABLES_A_EXPORTER = ["cube_activite", "tendances_unifiees", "volumes_unifies", "emergence", "sujets_lda",
                     "sujets_par_jour", "mentions_campagnes", "qualite_donnees", "reconciliation_controle", "dim_temps"]


def export(spark):
    for table in TABLES_A_EXPORTER:
        if not lakehouse.existe(spark, "gold", table):
            print(f"  (ignorée, absente pour le moment) {table}")
            continue
        lakehouse.exporter_postgres(lakehouse.lire(spark, "gold", table), table)
        print(f"  exportée vers PostgreSQL : serving.{table}")


ETAPES = {"reconciliation": reconciliation, "cube": cube, "emergence": emergence,
          "campagnes": campagnes, "export": export}


def main():
    analyseur = argparse.ArgumentParser()
    analyseur.add_argument("--etape", default="tout", choices=list(ETAPES) + ["tout"])
    args = analyseur.parse_args()
    spark = creer_session(f"gold_service_{args.etape}")
    for nom in (ETAPES if args.etape == "tout" else [args.etape]):
        ETAPES[nom](spark)
    spark.stop()


if __name__ == "__main__":
    main()
