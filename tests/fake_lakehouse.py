"""
Remplace commun/lakehouse.py par une version PARQUET pour tester la logique des jobs
sur un poste sans les jars Delta Lake (les opérations MERGE/DELETE propres à Delta ne sont pas couvertes).
"""
import os

from socialpulse import config
from socialpulse.commun import lakehouse


def installer():
    def existe(spark, couche, table):
        return os.path.exists(config.chemin(couche, table))

    def lire(spark, couche, table):
        return spark.read.parquet(config.chemin(couche, table))

    def lire_ou_vide(spark, couche, table, schema_ddl):
        return lire(spark, couche, table) if existe(spark, couche, table) else spark.createDataFrame([], schema_ddl)

    def ecrire(df, couche, table, mode="overwrite", **options):
        df.write.mode(mode).parquet(config.chemin(couche, table))

    def creer_table_vide_si_absente(spark, couche, table, schema_ddl):
        if not existe(spark, couche, table):
            spark.createDataFrame([], schema_ddl).write.parquet(config.chemin(couche, table))

    def exporter_postgres(df, table, schema="serving"):
        print(f"(test) export de {table}: {df.count()} lignes")

    for fonction in (existe, lire, lire_ou_vide, ecrire, creer_table_vide_si_absente, exporter_postgres):
        setattr(lakehouse, fonction.__name__, fonction)
