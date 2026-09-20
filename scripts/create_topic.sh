#!/usr/bin/env bash
# EDB022 - Atividade 8
# Cria (ou apenas confirma) o topico Kafka usado pelo pipeline, sem depender
# de auto-criacao. Util quando:
#   - o ambiente foi levantado antes do servico `kafka-init` existir;
#   - o container do Kafka foi reiniciado isoladamente (`docker compose
#     restart kafka`), sem reexecutar o `kafka-init`;
#   - voce quer conferir rapidamente se o topico existe.
set -euo pipefail

TOPIC="${KAFKA_TOPIC:-edb022.reclamacoes}"
CONTAINER="${KAFKA_CONTAINER:-edb022-kafka}"

echo "[create_topic] Verificando o container ${CONTAINER}..."
if ! docker exec "${CONTAINER}" true > /dev/null 2>&1; then
  echo "[create_topic] ERRO: container '${CONTAINER}' nao encontrado ou nao esta rodando." >&2
  echo "[create_topic] Rode 'docker compose up -d' em docker/ primeiro." >&2
  exit 1
fi

echo "[create_topic] Criando o topico '${TOPIC}' (--if-not-exists)..."
docker exec "${CONTAINER}" kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic "${TOPIC}" \
  --partitions 1 \
  --replication-factor 1

echo "[create_topic] Estado atual do topico:"
docker exec "${CONTAINER}" kafka-topics --bootstrap-server localhost:9092 --describe --topic "${TOPIC}"
