"""
SILVER (couche BATCH) : Bronze -> parsing -> nettoyage -> déduplication -> contrôle qualité GE.

Lambda : le batch RECALCULE Silver entièrement depuis Bronze (immuable). Si la logique change,
on relance simplement ce job (mode overwrite) : c'est la force de la couche batch.
Les lignes invalides ne sont pas perdues : elles vont en quarantaine avec la raison du rejet.
"""
from pyspark.sql import functions as F

from socialpulse.commun import lakehouse, nettoyage
from socialpulse.commun.schemas import SCHEMA_QUARANTAINE
from socialpulse.commun.spark_session import creer_session
from socialpulse.silver import qualite

COLONNES = nettoyage.COLONNES_SILVER


def main():
    spark = creer_session("silver_batch")
    lakehouse.creer_table_vide_si_absente(spark, "silver", "quarantaine", SCHEMA_QUARANTAINE)

    bronze = lakehouse.lire(spark, "bronze", "posts_batch")
    posts = nettoyage.typer_et_nettoyer(nettoyage.parser_posts(bronze))
    nb_avant = posts.count()
    posts = posts.dropDuplicates(["post_id"])          # déduplication (les doublons du rejeu disparaissent)
    controle = qualite.ajouter_controle_qualite(posts).cache()

    valides = controle.filter("est_valide").select(*COLONNES)
    rejets = (
        controle.filter(~F.col("est_valide"))
        .select(*COLONNES, F.lit("batch").alias("origine"), "raison_rejet", F.current_timestamp().alias("rejete_le"))
    )
    lakehouse.ecrire(valides, "silver", "posts_batch", mode="overwrite", overwriteSchema="true")
    # replaceWhere : on ne remplace que les rejets du batch, pas ceux du streaming
    lakehouse.ecrire(rejets, "silver", "quarantaine", mode="overwrite", replaceWhere="origine = 'batch'")

    # ---- Métriques de qualité (table Gold consultable dans Superset)
    nb_total = controle.count()
    nb_valides = controle.filter("est_valide").count()
    detail = qualite.resume_par_regle(controle.filter(~F.col("est_valide"))).collect()
    lignes = [("TOTAL", nb_total - nb_valides)] + [(r.regle, r.nb_rejets) for r in detail]
    metriques = spark.createDataFrame(lignes, "regle string, nb_rejets long").select(
        F.current_timestamp().alias("horodatage"),
        F.lit("batch").alias("origine"),
        "regle", "nb_rejets",
        F.lit(nb_total).alias("nb_total"),
    )
    lakehouse.ecrire(metriques, "gold", "qualite_donnees", mode="append")

    print(f"Lignes Bronze : {nb_avant} | après déduplication : {nb_total} | valides : {nb_valides} "
          f"| rejetées : {nb_total - nb_valides} ({100 * (nb_total - nb_valides) / max(nb_total, 1):.2f} %)")
    spark.stop()


if __name__ == "__main__":
    main()
