"""
Petites fonctions utilitaires pour lire / écrire le lakehouse Delta
et exporter les tables Gold vers PostgreSQL (couche de service).
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from socialpulse import config


def existe(spark: SparkSession, couche: str, table: str) -> bool:
    return DeltaTable.isDeltaTable(spark, config.chemin(couche, table))


def lire(spark: SparkSession, couche: str, table: str) -> DataFrame:
    return spark.read.format("delta").load(config.chemin(couche, table))


def lire_ou_vide(spark: SparkSession, couche: str, table: str, schema_ddl: str) -> DataFrame:
    """Lit une table Delta, ou renvoie un DataFrame vide si elle n'existe pas encore
    (ex. la table de la couche vitesse avant le démarrage du streaming)."""
    if existe(spark, couche, table):
        return lire(spark, couche, table)
    return spark.createDataFrame([], schema_ddl)


def ecrire(df: DataFrame, couche: str, table: str, mode: str = "overwrite", **options) -> None:
    writer = df.write.format("delta").mode(mode)
    for cle, valeur in options.items():
        writer = writer.option(cle, valeur)
    writer.save(config.chemin(couche, table))


def creer_table_vide_si_absente(spark: SparkSession, couche: str, table: str, schema_ddl: str) -> None:
    """Un flux Delta ne peut pas lire une table qui n'existe pas : on la crée vide."""
    if not existe(spark, couche, table):
        spark.createDataFrame([], schema_ddl).write.format("delta").save(config.chemin(couche, table))


def upsert(spark: SparkSession, df: DataFrame, couche: str, table: str, cles: list) -> None:
    """MERGE Delta : met à jour la ligne si la clé existe, sinon l'insère."""
    if not existe(spark, couche, table):
        ecrire(df, couche, table, mode="append")
        return
    condition = " AND ".join(f"t.{c} = s.{c}" for c in cles)
    (
        DeltaTable.forPath(spark, config.chemin(couche, table)).alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def inserer_si_absent(spark: SparkSession, df: DataFrame, couche: str, table: str, cles: list) -> None:
    """MERGE insert-only : c'est notre déduplication idempotente (rejouer un lot ne crée pas de doublon)."""
    if not existe(spark, couche, table):
        ecrire(df, couche, table, mode="append")
        return
    condition = " AND ".join(f"t.{c} = s.{c}" for c in cles)
    (
        DeltaTable.forPath(spark, config.chemin(couche, table)).alias("t")
        .merge(df.alias("s"), condition)
        .whenNotMatchedInsertAll()
        .execute()
    )


def exporter_postgres(df: DataFrame, table: str, schema: str = "serving") -> None:
    """Copie une table Gold vers PostgreSQL (couche de service lue par Superset / Grafana).
    'truncate' vide la table sans la supprimer : les droits de lecture sont conservés."""
    (
        df.write.format("jdbc")
        .option("url", config.PG_JDBC_URL)
        .option("dbtable", f"{schema}.{table}")
        .option("user", config.PG_UTILISATEUR)
        .option("password", config.PG_MOT_DE_PASSE)
        .option("driver", "org.postgresql.Driver")
        .option("truncate", "true")
        .mode("overwrite")
        .save()
    )
