"""
DAG de rafraîchissement : toutes les 10 minutes, fusionne la couche batch et la couche vitesse
(réconciliation, cube, émergence, campagnes) puis met à jour PostgreSQL pour Superset.
C'est la "couche de service" de l'architecture Lambda.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="socialpulse_rafraichissement",
    description="Couche de service Lambda : fusion batch + temps réel toutes les 10 minutes",
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=9)},
    tags=["socialpulse", "lambda", "service"],
) as dag:
    BashOperator(
        task_id="gold_service_tout",
        bash_command="cd /opt/socialpulse && /home/airflow/venv-spark/bin/python -m socialpulse.gold.gold_service --etape tout",
    )
