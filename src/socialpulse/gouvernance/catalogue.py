"""
GOUVERNANCE : catalogue de métadonnées + lignage + registre RGPD.

Pour chaque table du lakehouse on combine :
  - les métadonnées décrites à la main (catalogue_metadonnees.yml) : description, propriétaire,
    classification, présence de PII, durée de conservation ;
  - les métadonnées techniques lues dans Delta : colonnes, types, nombre de lignes, dernière mise à jour.
Le résultat est écrit dans PostgreSQL (schéma `gouvernance`) et consultable dans Superset.
"""
import os

import yaml
from delta.tables import DeltaTable

from socialpulse import config
from socialpulse.commun import lakehouse, postgres
from socialpulse.commun.spark_session import creer_session

FICHIER = os.path.join(os.path.dirname(__file__), "catalogue_metadonnees.yml")


def main():
    with open(FICHIER, encoding="utf-8") as f:
        meta = yaml.safe_load(f)
    sensibles = meta["colonnes_sensibles"]
    spark = creer_session("catalogue")

    tables, colonnes, lignage = [], [], []
    for t in meta["tables"]:
        couche, nom = t["couche"], t["nom"]
        nb_lignes, derniere_maj, schema = None, None, []
        if lakehouse.existe(spark, couche, nom):
            df = lakehouse.lire(spark, couche, nom)
            nb_lignes = df.count()
            schema = [(c.name, c.dataType.simpleString()) for c in df.schema.fields]
            historique = DeltaTable.forPath(spark, config.chemin(couche, nom)).history(1).collect()
            derniere_maj = str(historique[0]["timestamp"]) if historique else None
        tables.append((couche, nom, t["description"], t["source"], t["proprietaire"], t["classification"],
                       t["contient_pii"], t["retention"], nb_lignes, len(schema), derniere_maj))
        for col, type_col in schema:
            colonnes.append((couche, nom, col, type_col, col in sensibles, sensibles.get(col)))
        for amont in t["amont"]:
            lignage.append((amont, f"{couche}.{nom}"))

    traitements = [(f["nom"], f["base_legale"], f["duree_conservation"], f["destinataires"]) for f in meta["finalites_rgpd"]]

    for table in ("catalogue_tables", "catalogue_colonnes", "lignage", "registre_traitements"):
        postgres.executer(f"TRUNCATE gouvernance.{table}")
    postgres.executer_lignes(
        "INSERT INTO gouvernance.catalogue_tables (couche, nom, description, source, proprietaire, classification, "
        "contient_pii, retention, nb_lignes, nb_colonnes, derniere_maj) VALUES %s", tables)
    postgres.executer_lignes(
        "INSERT INTO gouvernance.catalogue_colonnes (couche, table_nom, colonne, type, sensible, traitement) VALUES %s", colonnes)
    postgres.executer_lignes("INSERT INTO gouvernance.lignage (amont, aval) VALUES %s", lignage)
    postgres.executer_lignes(
        "INSERT INTO gouvernance.registre_traitements (finalite, base_legale, duree_conservation, destinataires) VALUES %s",
        traitements)
    print(f"Catalogue mis à jour : {len(tables)} tables, {len(colonnes)} colonnes, {len(lignage)} liens de lignage")
    spark.stop()


if __name__ == "__main__":
    main()
