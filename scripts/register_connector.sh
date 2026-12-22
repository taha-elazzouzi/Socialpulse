#!/bin/sh
# Enregistre le connecteur Debezium dans Kafka Connect (attend que Connect soit prêt).
until curl -s -f http://kafka-connect:8083/connectors > /dev/null; do
  echo "En attente de Kafka Connect..."; sleep 5
done
curl -s -X DELETE http://kafka-connect:8083/connectors/cdc-campagnes > /dev/null || true
curl -s -X POST -H "Content-Type: application/json" \
     --data @/connectors/debezium-postgres.json http://kafka-connect:8083/connectors
echo
echo "Connecteur Debezium enregistré."
