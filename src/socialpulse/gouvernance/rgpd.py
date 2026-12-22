"""
RGPD : droit à l'effacement et durée de conservation.

  python -m socialpulse.gouvernance.rgpd effacer --auteur did:plc:000123
  python -m socialpulse.gouvernance.rgpd retention --jours 30

Effacement : on calcule le pseudonyme de l'auteur, puis on supprime ses lignes dans TOUTES les
couches (Bronze via l'identifiant brut, Silver/Gold via le hash). Un DELETE Delta ne supprime
pas physiquement les anciens fichiers : il faut ensuite un VACUUM pour les effacer vraiment.
Le journal d'audit ne garde que le hash (jamais l'identifiant en clair).
"""
import argparse

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse, postgres
from socialpulse.commun.spark_session import creer_session

TABLES_PAR_HASH = [("silver", "posts_batch"), ("silver", "posts_speed"), ("silver", "quarantaine"),
                   ("gold", "faits_posts"), ("gold", "faits_posts_speed")]
TABLES_BRONZE_POSTS = [("bronze", "posts_batch"), ("bronze", "posts_stream")]


def _supprimer(spark, couche, table, condition) -> int:
    """Supprime les lignes qui satisfont la condition et renvoie leur nombre."""
    if not lakehouse.existe(spark, couche, table):
        return 0
    avant = lakehouse.lire(spark, couche, table).filter(condition).count()
    if avant:
        DeltaTable.forPath(spark, config.chemin(couche, table)).delete(condition)
    return avant


def _vacuum(spark, tables, immediat: bool):
    if immediat:   # démonstration : supprime les anciens fichiers tout de suite (déconseillé en production)
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for couche, table in tables:
        if lakehouse.existe(spark, couche, table):
            DeltaTable.forPath(spark, config.chemin(couche, table)).vacuum(0 if immediat else 168)


def effacer(spark, auteur_id: str, immediat: bool):
    hash_auteur = spark.range(1).select(
        F.sha2(F.concat(F.lit(config.RGPD_SEL), F.lit(auteur_id)), 256)).first()[0]
    total = 0
    for couche, table in TABLES_PAR_HASH:
        n = _supprimer(spark, couche, table, F.col("auteur_hash") == hash_auteur)
        print(f"  {couche}.{table} : {n} ligne(s) supprimée(s)")
        total += n
    for couche, table in TABLES_BRONZE_POSTS:
        n = _supprimer(spark, couche, table, F.get_json_object("valeur", "$.auteur_id") == auteur_id)
        print(f"  {couche}.{table} : {n} ligne(s) supprimée(s)")
        total += n
    _vacuum(spark, TABLES_PAR_HASH + TABLES_BRONZE_POSTS, immediat)
    postgres.executer("INSERT INTO gouvernance.journal_effacements (auteur_hash, nb_lignes_supprimees, vacuum_immediat) "
                      "VALUES (%s, %s, %s)", (hash_auteur, total, immediat))
    print(f"Effacement terminé : {total} ligne(s). Trace d'audit enregistrée (hash uniquement).")


def retention(spark, jours: int, immediat: bool):
    """Supprime les données Bronze plus anciennes que la durée de conservation."""
    limite = F.expr(f"current_timestamp() - INTERVAL {jours} DAYS")
    for couche, table in TABLES_BRONZE_POSTS:
        n = _supprimer(spark, couche, table, F.col("ingestion_ts") < limite)
        print(f"  {couche}.{table} : {n} ligne(s) expirée(s)")
    _vacuum(spark, TABLES_BRONZE_POSTS, immediat)


def main():
    analyseur = argparse.ArgumentParser()
    sous = analyseur.add_subparsers(dest="commande", required=True)
    a = sous.add_parser("effacer")
    a.add_argument("--auteur", required=True, help="identifiant d'auteur en clair, ex. did:plc:000123")
    a.add_argument("--immediat", action="store_true", help="VACUUM sans délai (démo)")
    r = sous.add_parser("retention")
    r.add_argument("--jours", type=int, default=30)
    r.add_argument("--immediat", action="store_true")
    args = analyseur.parse_args()
    spark = creer_session("rgpd")
    if args.commande == "effacer":
        effacer(spark, args.auteur, args.immediat)
    else:
        retention(spark, args.jours, args.immediat)
    spark.stop()


if __name__ == "__main__":
    main()
