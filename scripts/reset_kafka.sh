#!/usr/bin/env bash
# EDB022 - Atividade 8
# Recria os containers do zero (down + up), preservando os dados do
# Postgres (tem volume nomeado) mas descartando o estado do Zookeeper/Kafka
# (propositalmente efemero).
#
# Use isto quando o Kafka falhar ao subir com:
#   org.apache.zookeeper.KeeperException$NodeExistsException: ...
#   node already exists and owner '...' does not match current session
#
# Isso acontece quando o Kafka e encerrado de forma nao-limpa (reboot da
# maquina, `docker kill`, Docker Desktop reiniciado abruptamente): ele nao
# tem chance de se desregistrar do Zookeeper antes de sumir, e o Zookeeper
# guarda um registro orfao do broker que impede o proximo start. Um simples
# `docker compose restart`/`up -d` reaproveita os containers existentes (e
# o estado orfao junto); e preciso recria-los.
set -euo pipefail

cd "$(dirname "$0")/../docker"

echo "[reset_kafka] Derrubando os containers (Postgres preserva os dados via volume nomeado)..."
docker compose down

echo "[reset_kafka] Subindo tudo de novo..."
docker compose up -d

echo "[reset_kafka] Pronto. Acompanhe 'docker compose logs -f kafka-init' ate ver o topico criado."
