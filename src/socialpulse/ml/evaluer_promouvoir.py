"""
MLOps : choisit le meilleur modèle du dernier entraînement et le PROMEUT en "champion".

Règles (quality gate) :
  1. le meilleur F1 du dernier lot doit dépasser le seuil (0.70 par défaut), sinon la tâche ÉCHOUE
     et Airflow arrête le pipeline : on ne met jamais un mauvais modèle en production ;
  2. il doit faire au moins aussi bien que le champion actuel (si un champion existe).
Le champion est enregistré dans le Model Registry MLflow (alias "champion") et copié dans le
lakehouse (modeles/sentiment_champion) où le batch ET le streaming vont le lire.
"""
import os
import sys

import mlflow
import mlflow.spark
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from socialpulse import config
from socialpulse.commun.spark_session import creer_session
from socialpulse.ml.entrainer_sentiment import NOM_EXPERIENCE

NOM_MODELE = "socialpulse_sentiment"


def main():
    mlflow.set_tracking_uri(config.MLFLOW_URI)
    client = MlflowClient()
    experience = client.get_experiment_by_name(NOM_EXPERIENCE)
    dernier = client.search_runs([experience.experiment_id], order_by=["attributes.start_time DESC"], max_results=1)[0]
    session_id = dernier.data.tags["session_id"]
    runs = client.search_runs([experience.experiment_id], filter_string=f"tags.session_id = '{session_id}'")
    meilleur = max(runs, key=lambda r: r.data.metrics["f1"])
    f1 = meilleur.data.metrics["f1"]
    print(f"Meilleur modèle du lot {session_id} : {meilleur.data.params['algorithme']} (F1 = {f1:.3f})")

    if f1 < config.SEUIL_F1_PROMOTION:
        print(f"ÉCHEC : F1 {f1:.3f} < seuil {config.SEUIL_F1_PROMOTION}. Aucune promotion.")
        sys.exit(1)

    chemin_champion = config.chemin("modeles", "sentiment_champion")
    f1_champion = None
    try:
        version_champion = client.get_model_version_by_alias(NOM_MODELE, "champion")
        f1_champion = client.get_run(version_champion.run_id).data.metrics["f1"]
    except MlflowException:
        print("Pas encore de champion dans le registre.")

    if f1_champion is not None and f1 < f1_champion and os.path.exists(chemin_champion):
        print(f"Le champion actuel (F1 = {f1_champion:.3f}) reste meilleur. On le conserve.")
        return

    version = mlflow.register_model(f"runs:/{meilleur.info.run_id}/modele", NOM_MODELE)
    client.set_registered_model_alias(NOM_MODELE, "champion", version.version)
    print(f"Version {version.version} promue 'champion' dans le registre MLflow.")

    # Copie du modèle dans le lakehouse pour le batch et le streaming
    spark = creer_session("promotion_modele", delta=False)
    modele = mlflow.spark.load_model(f"runs:/{meilleur.info.run_id}/modele")
    modele.write().overwrite().save(chemin_champion)
    print(f"Modèle champion copié dans {chemin_champion}")
    spark.stop()


if __name__ == "__main__":
    main()
