"""
Configure Superset via son API REST : connexion à PostgreSQL (lecteur BI en lecture seule)
et création des jeux de données (datasets) à partir des tables Gold exportées.

Lancement (après un premier export Gold) :
  docker compose --profile outils run --rm jobs python /app/superset/bootstrap_superset.py
Les graphiques et le dashboard se construisent ensuite dans l'interface (voir README).
"""
import os
import sys

import requests

URL = os.getenv("SUPERSET_URL", "http://superset:8088")
MOT_DE_PASSE = os.getenv("SUPERSET_ADMIN_PASSWORD", "admin")
DATASETS = [("serving", t) for t in (
    "cube_activite", "tendances_unifiees", "volumes_unifies", "emergence", "sujets_lda", "sujets_par_jour",
    "mentions_campagnes", "qualite_donnees", "reconciliation_controle", "dim_temps")] + [
    ("gouvernance", t) for t in ("catalogue_tables", "catalogue_colonnes", "lignage", "registre_traitements")]


def main():
    r = requests.post(f"{URL}/api/v1/security/login",
                      json={"username": "admin", "password": MOT_DE_PASSE, "provider": "db", "refresh": True})
    r.raise_for_status()
    entetes = {"Authorization": f"Bearer {r.json()['access_token']}"}

    r = requests.post(f"{URL}/api/v1/database/", headers=entetes, json={
        "database_name": "Entrepot SocialPulse",
        "sqlalchemy_uri": "postgresql+psycopg2://bi_lecteur:bi_lecteur_pwd@postgres:5432/entrepot",
        "expose_in_sqllab": True,
    })
    if r.status_code in (200, 201):
        id_base = r.json()["id"]
    else:                                              # la base existe peut-être déjà
        bases = requests.get(f"{URL}/api/v1/database/", headers=entetes).json()["result"]
        id_base = next(b["id"] for b in bases if b["database_name"] == "Entrepot SocialPulse")
    print(f"Base de données Superset : id {id_base}")

    for schema, table in DATASETS:
        r = requests.post(f"{URL}/api/v1/dataset/", headers=entetes,
                          json={"database": id_base, "schema": schema, "table_name": table})
        etat = "créé" if r.status_code in (200, 201) else f"ignoré ({r.status_code}: table absente ou déjà créée)"
        print(f"  dataset {schema}.{table} : {etat}")


if __name__ == "__main__":
    sys.exit(main())
