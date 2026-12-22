"""
DAG principal : orchestre TOUTE la chaîne batch + ML + gouvernance de SocialPulse.

  historique -> Bronze -> Silver (+Great Expectations) -> features -> entraînement (MLflow)
  -> quality gate + promotion du modèle champion -> sujets LDA -> Gold batch
  -> CDC Debezium (Bronze/Silver) -> réconciliation batch+vitesse -> cube -> émergence
  -> campagnes -> export PostgreSQL (Superset/Grafana) -> catalogue de gouvernance

Les tâches sont séquentielles (max_active_tasks=1) : chaque job Spark utilise ~2 Go de RAM.
Le streaming (couche vitesse) tourne à part, dans le conteneur `speed-layer`.
"""
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PYTHON = "/home/airflow/venv-spark/bin/python"        # environnement Python avec Spark, GE, MLflow


def job(task_id: str, module: str, args: str = "", **kwargs) -> BashOperator:
    """Une tâche = un job Spark lancé avec `python -m <module>`."""
    return BashOperator(task_id=task_id, bash_command=f"cd /opt/socialpulse && {PYTHON} -m {module} {args}", **kwargs)


def controler_couche_vitesse():
    """Vérifie que le streaming a traité des lots récemment (avertit sans bloquer le batch)."""
    conn = psycopg2.connect(host="postgres", dbname="entrepot", user="pipeline", password="pipeline_pwd")
    with conn, conn.cursor() as cur:
        cur.execute("SELECT max(horodatage), count(*) FROM serving.metriques_streaming")
        dernier, nb = cur.fetchone()
    conn.close()
    if dernier is None:
        print("AVERTISSEMENT : la couche vitesse n'a encore traité aucun lot (conteneur speed-layer démarré ?).")
    else:
        print(f"Couche vitesse OK : dernier micro-lot à {dernier} ({nb} lots sur 24 h).")


with DAG(
    dag_id="socialpulse_batch_ml",
    description="Chaîne batch Lambda : Bronze/Silver/Gold, ML, MLflow, gouvernance",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["socialpulse", "lambda", "batch", "ml"],
) as dag:
    controle_vitesse = PythonOperator(task_id="controle_couche_vitesse", python_callable=controler_couche_vitesse)

    generer_historique = BashOperator(
        task_id="generer_historique_si_absent",
        bash_command=(
            f'ls /data/historique/*.jsonl > /dev/null 2>&1 || '
            f'(cd /opt/socialpulse && {PYTHON} -m socialpulse.ingestion.generateur --jours 10 --posts-par-heure 1000)'
        ),
    )
    bronze_batch = job("bronze_batch", "socialpulse.bronze.bronze_batch")
    silver_batch = job("silver_batch_great_expectations", "socialpulse.silver.silver_batch")
    features = job("features_ml", "socialpulse.ml.preparer_features")
    entrainement = job("entrainer_sentiment_mlflow", "socialpulse.ml.entrainer_sentiment")
    promotion = job("evaluer_et_promouvoir_modele", "socialpulse.ml.evaluer_promouvoir")
    sujets = job("entrainer_sujets_lda", "socialpulse.ml.entrainer_sujets")
    gold_batch = job("gold_batch", "socialpulse.gold.gold_batch")
    bronze_cdc = job("bronze_cdc_debezium", "socialpulse.bronze.bronze_cdc")
    silver_campagnes = job("silver_campagnes", "socialpulse.silver.silver_campagnes")
    reconciliation = job("reconciliation_batch_vitesse", "socialpulse.gold.gold_service", "--etape reconciliation")
    cube = job("cube_spark_sql", "socialpulse.gold.gold_service", "--etape cube")
    emergence = job("sujets_emergents", "socialpulse.gold.gold_service", "--etape emergence")
    campagnes = job("mentions_campagnes", "socialpulse.gold.gold_service", "--etape campagnes")
    export = job("export_vers_postgres", "socialpulse.gold.gold_service", "--etape export")
    catalogue = job("catalogue_gouvernance", "socialpulse.gouvernance.catalogue")

    (controle_vitesse >> generer_historique >> bronze_batch >> silver_batch >> features >> entrainement
     >> promotion >> sujets >> gold_batch >> bronze_cdc >> silver_campagnes >> reconciliation
     >> cube >> emergence >> campagnes >> export >> catalogue)
