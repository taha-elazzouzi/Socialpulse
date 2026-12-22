#!/bin/bash
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname SocialPulse \
    --email admin@socialpulse.local --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true
superset init
exec /usr/bin/run-server.sh
