"""
ML : entraîne et ÉVALUE plusieurs modèles de sentiment (MLlib) et suit tout dans MLflow.

Deux algorithmes sont comparés sur le même jeu de test :
  - régression logistique multinomiale
  - Naive Bayes
Pour chaque run MLflow on enregistre : paramètres, métriques (F1, accuracy, précision, rappel),
matrice de confusion et le modèle lui-même. Le choix du "champion" se fait ensuite dans
evaluer_promouvoir.py (tâche suivante du DAG Airflow).
"""
import os
import time

import mlflow
import mlflow.spark
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.sql import functions as F

from socialpulse import config
from socialpulse.commun import lakehouse
from socialpulse.commun.schemas import ETIQUETTES
from socialpulse.commun.sentiment import COLONNES_NUMERIQUES
from socialpulse.commun.spark_session import creer_session
from socialpulse.ml.pipeline_sentiment import ajouter_label, construire_pipeline

NOM_EXPERIENCE = "socialpulse_sentiment"
MAX_LIGNES = int(os.getenv("MAX_LIGNES_ENTRAINEMENT", "150000"))
NB_FEATURES = 8192


def candidats() -> dict:
    return {
        "regression_logistique": LogisticRegression(
            maxIter=20, regParam=0.01, family="multinomial", featuresCol="features", labelCol="label"),
        "naive_bayes": NaiveBayes(smoothing=1.0, modelType="multinomial", featuresCol="features", labelCol="label"),
    }


def matrice_confusion(predictions) -> dict:
    lignes = predictions.groupBy("label", "prediction").count().collect()
    matrice = {reel: {pred: 0 for pred in ETIQUETTES} for reel in ETIQUETTES}
    for r in lignes:
        matrice[ETIQUETTES[int(r["label"])]][ETIQUETTES[int(r["prediction"])]] = r["count"]
    return matrice


def main():
    spark = creer_session("entrainement_sentiment")
    mlflow.set_tracking_uri(config.MLFLOW_URI)
    mlflow.set_experiment(NOM_EXPERIENCE)

    donnees = ajouter_label(lakehouse.lire(spark, "gold", "features_sentiment"))
    total = donnees.count()
    if total > MAX_LIGNES:                                   # on limite pour tenir en mémoire
        donnees = donnees.sample(fraction=MAX_LIGNES / total, seed=42)
    train, test = donnees.randomSplit([0.8, 0.2], seed=42)
    train, test = train.cache(), test.cache()
    nb_train, nb_test = train.count(), test.count()
    print(f"Entraînement : {nb_train} lignes | test : {nb_test} lignes")

    session_id = time.strftime("%Y%m%d-%H%M%S")              # identifie ce lot d'entraînements
    metriques_a_calculer = {"f1": "f1", "accuracy": "accuracy",
                            "precision": "weightedPrecision", "rappel": "weightedRecall"}

    for nom, classifieur in candidats().items():
        with mlflow.start_run(run_name=f"{nom}_{session_id}"):
            mlflow.set_tag("session_id", session_id)
            mlflow.log_params({
                "algorithme": nom, "nb_features_tfidf": NB_FEATURES, "variables_numeriques": ",".join(COLONNES_NUMERIQUES),
                "nb_lignes_train": nb_train, "nb_lignes_test": nb_test,
            })
            debut = time.time()
            modele = construire_pipeline(classifieur, NB_FEATURES).fit(train)
            mlflow.log_metric("duree_entrainement_s", time.time() - debut)

            predictions = modele.transform(test).cache()
            resultats = {}
            for cle, nom_metrique in metriques_a_calculer.items():
                evaluateur = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName=nom_metrique)
                resultats[cle] = evaluateur.evaluate(predictions)
            mlflow.log_metrics(resultats)
            mlflow.log_dict(matrice_confusion(predictions), "matrice_confusion.json")
            mlflow.spark.log_model(modele, artifact_path="modele")
            print(f"{nom:24s} F1={resultats['f1']:.3f} accuracy={resultats['accuracy']:.3f}")
            predictions.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
