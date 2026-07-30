#!/bin/sh
# Enregistre le connector S3 Sink citybikes.raw -> bronze/city-bike.
set -eu

apk add --no-cache curl >/dev/null

: "${IPSSI_S3_BUCKET:?IPSSI_S3_BUCKET manquant}"
: "${IPSSI_S3_ENDPOINT:?IPSSI_S3_ENDPOINT manquant}"
: "${IPSSI_S3_REGION:?IPSSI_S3_REGION manquant}"

CONNECT_URL="${CONNECT_URL:-http://kafka-connect:8083}"
CONNECTOR_NAME="citybikes-s3-sink"
CONFIG_TEMPLATE="/connect-config/citybikes-s3-sink.json"
CONFIG_RENDERED="/tmp/${CONNECTOR_NAME}.json"

sed \
  -e "s#__S3_BUCKET__#${IPSSI_S3_BUCKET}#g" \
  -e "s#__S3_ENDPOINT__#${IPSSI_S3_ENDPOINT}#g" \
  -e "s#__S3_REGION__#${IPSSI_S3_REGION}#g" \
  "$CONFIG_TEMPLATE" > "$CONFIG_RENDERED"

echo "Attente de la disponibilité de Kafka Connect (${CONNECT_URL})..."
for i in $(seq 1 30); do
  if curl -sf "${CONNECT_URL}/connectors" > /dev/null; then
    break
  fi
  sleep 2
done

echo "Enregistrement du connector ${CONNECTOR_NAME}..."
http_code=$(curl -s -o /tmp/register-response.json -w "%{http_code}" \
  -X PUT -H "Content-Type: application/json" \
  --data @"$CONFIG_RENDERED" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

cat /tmp/register-response.json
echo ""

if [ "$http_code" != "200" ] && [ "$http_code" != "201" ]; then
  echo "Échec de l'enregistrement du connector (HTTP ${http_code})" >&2
  exit 1
fi

echo "Connector ${CONNECTOR_NAME} enregistré (HTTP ${http_code})."
