#!/bin/bash
set -e
airflow db migrate
airflow users create --username admin --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
    --firstname Admin --lastname SocialPulse --role Admin --email admin@socialpulse.local || true
airflow scheduler &
exec airflow webserver --port 8080
