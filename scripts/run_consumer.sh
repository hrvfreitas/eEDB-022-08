#!/usr/bin/env bash
# EDB022 - Atividade 8
# Sobe o consumidor PySpark com:
#   1. o conector Kafka correto para a versao de Spark/Scala instalada no
#      ambiente (evita o NoSuchMethodError de misturar jars de Scala 2.12
#      com uma distribuicao Spark de Scala 2.13);
#   2. o timezone da JVM forcado para UTC — o driver pgjdbc envia o
#      timezone padrao da JVM como parametro de startup da conexao, e um
#      alias legado (ex.: "Brazil/East") pode nao existir no catalogo de
#      timezones da imagem do Postgres no Docker, derrubando a conexao com
#      `FATAL: invalid value for parameter "TimeZone"` (o Spark SQL redige
#      isso como o generico [FAILED_JDBC.CONNECTION] — ver "Erros comuns"
#      no README);
#   3. a JVM forcada a preferir IPv4, como defesa adicional caso
#      "localhost" resolva para ::1 em algum ambiente.
#
# JAVA_TOOL_OPTIONS e lido pela propria JVM (nao pelo Spark), entao
# funciona tanto sob spark-submit quanto sob `python consumer/spark_consumer.py`
# direto — ao contrario de configurar isso via SparkSession.builder, que
# roda tarde demais quando a JVM ja foi iniciada por um spark-submit externo.
set -euo pipefail

cd "$(dirname "$0")/.."

PACKAGES="$(python -c 'from common.spark_packages import maven_packages; print(maven_packages())')"

export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Duser.timezone=UTC -Djava.net.preferIPv4Stack=true"

echo "[run_consumer] Spark packages: ${PACKAGES}"
exec spark-submit --packages "${PACKAGES}" consumer/spark_consumer.py "$@"
