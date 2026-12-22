#!/bin/bash
# Exécuté une seule fois au premier démarrage de PostgreSQL.
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<SQL
CREATE ROLE pipeline LOGIN PASSWORD 'pipeline_pwd';
CREATE ROLE debezium LOGIN REPLICATION PASSWORD 'debezium_pwd';
CREATE ROLE airflow LOGIN PASSWORD 'airflow_pwd';
CREATE ROLE mlflow LOGIN PASSWORD 'mlflow_pwd';
CREATE ROLE superset LOGIN PASSWORD 'superset_pwd';
CREATE DATABASE entrepot OWNER pipeline;
CREATE DATABASE source_marketing OWNER pipeline;
CREATE DATABASE airflow OWNER airflow;
CREATE DATABASE mlflow OWNER mlflow;
CREATE DATABASE superset OWNER superset;
SQL
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d entrepot -f /sql/10_serving.sql
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d source_marketing -f /sql/20_source_marketing.sql
# La table campagnes appartient à l'admin ici ; pipeline doit pouvoir la modifier pour les démos CDC
psql -U "$POSTGRES_USER" -d source_marketing -c "GRANT ALL ON campagnes TO pipeline; GRANT USAGE, SELECT ON SEQUENCE campagnes_id_seq TO pipeline;"
