"""
EDB022 - Atividade 8 - Consumidor
Job PySpark com Structured Streaming: consome o topico Kafka
`edb022.reclamacoes`, enriquece cada micro-lote consultando a tabela
`bancos` via JDBC no Postgres local, e grava o resultado em disco
(output/reclamacoes_bancos/), particionado por data de processamento.

O casamento entre as duas fontes e feito pelo nome normalizado da
instituicao: em Reclamacoes ela aparece como "BRADESCO (conglomerado)",
enquanto em Bancos aparece como "BRADESCO - PRUDENCIAL".

A execucao gera dois tipos de log estruturado (ver README, secao
"Sistema de logs"):
  - logs/queue.log    — o que aconteceu do lado da fila Kafka (offsets,
                        mensagens lidas por lote, throughput), via
                        common.queue_listener.QueueProgressListener;
  - logs/consumer.log — o resultado do enriquecimento de cada lote
                        (quantos registros, cobertura da juncao por CNPJ/nome).

Execucao:
    ./scripts/run_consumer.sh
"""
import logging
import os
import sys
import time
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    date_format,
    from_json,
    lit,
    udf,
    when,
)
from pyspark.sql.types import StringType, StructField, StructType

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common.logging_config import get_logger, log_event  # noqa: E402
from common.normalize import normalize_cnpj, normalize_nome  # noqa: E402
from common.queue_listener import QueueProgressListener  # noqa: E402
from common.spark_packages import maven_packages  # noqa: E402

load_dotenv()

logger = get_logger("consumer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "edb022.reclamacoes")
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "latest")

# "streaming" (padrao): fica rodando indefinidamente, reagindo a novas
# mensagens a cada 10s, ate Ctrl+C.
# "once" / "serial" / "batch": processa o que ja estiver disponivel no
# topico (respeitando KAFKA_STARTING_OFFSETS e o checkpoint existente) e
# encerra sozinho — util para depuracao e para rodar como um passo unico
# de pipeline, sem precisar interromper manualmente.
TRIGGER_MODE = os.environ.get("TRIGGER_MODE", "streaming").strip().lower()
_MODOS_SERIAL = {"once", "serial", "batch"}

JDBC_URL = os.environ.get("JDBC_URL", "jdbc:postgresql://127.0.0.1:5433/case_dados")
JDBC_USER = os.environ.get("DB_USER", "postgres")
JDBC_PASSWORD = os.environ.get("DB_PASSWORD", "postgres")

# Usados apenas pela checagem de prontidao (wait_for_postgres); o Spark em si
# le pelo JDBC_URL acima. Mantidos com os mesmos nomes/defaults usados em
# producer/load_bancos.py para nao exigir configuracao duplicada no .env.
# "127.0.0.1" (nao "localhost") de proposito — ver "Erros comuns" no README:
# o driver JDBC (Java) e o psycopg2 podem resolver "localhost" para
# enderecos diferentes (IPv6 vs IPv4) na mesma maquina.
DB_HOST = os.environ.get("DB_HOST", "127.0.0.1")
DB_PORT = os.environ.get("DB_PORT", "5433")
DB_NAME = os.environ.get("DB_NAME", "case_dados")

OUTPUT_PATH = os.environ.get("OUTPUT_PATH", "output/reclamacoes_bancos")
CHECKPOINT_PATH = os.environ.get("CHECKPOINT_PATH", "output/_checkpoints/reclamacoes_bancos")

# Schema das mensagens publicadas pelo producer (colunas ja em snake_case).
# Todos os campos sao lidos como string: o CSV de origem usa " " para
# ausencia de valor e virgula como separador decimal no campo `indice`.
RECLAMACAO_SCHEMA = StructType(
    [
        StructField("ano", StringType(), True),
        StructField("trimestre", StringType(), True),
        StructField("categoria", StringType(), True),
        StructField("tipo", StringType(), True),
        StructField("cnpj_if", StringType(), True),
        StructField("instituicao_financeira", StringType(), True),
        StructField("indice", StringType(), True),
        StructField("qtd_reclamacoes_reguladas_procedentes", StringType(), True),
        StructField("qtd_reclamacoes_reguladas_outras", StringType(), True),
        StructField("qtd_reclamacoes_nao_reguladas", StringType(), True),
        StructField("qtd_total_reclamacoes", StringType(), True),
        StructField("qtd_total_clientes_ccs_scr", StringType(), True),
        StructField("qtd_clientes_ccs", StringType(), True),
        StructField("qtd_clientes_scr", StringType(), True),
        StructField("arquivo_origem", StringType(), True),
    ]
)

normalize_nome_udf = udf(normalize_nome, StringType())
normalize_cnpj_udf = udf(normalize_cnpj, StringType())


def build_spark_session() -> SparkSession:
    """Cria a SparkSession.

    Quando o script e executado direto (`python consumer/spark_consumer.py`),
    a JVM ainda nao subiu, entao conseguimos declarar aqui as dependencias
    Maven ja casadas com a versao de Spark/Scala instalada, e tambem:

      - forcar `user.timezone=UTC`: o driver pgjdbc envia o timezone padrao
        da JVM como parametro de startup da conexao. Se esse timezone for um
        alias legado (ex.: "Brazil/East", em vez de "America/Sao_Paulo") que
        a imagem do Postgres no Docker nao reconhece, a conexao e recusada
        com `FATAL: invalid value for parameter "TimeZone"` — um erro que o
        Spark SQL redige como o generico `[FAILED_JDBC.CONNECTION]`. UTC e
        reconhecido por qualquer instalacao Postgres, entao elimina o
        problema na raiz sem depender do timezone configurado no SO;
      - forcar IPv4 (`preferIPv4Stack`): defesa adicional, inofensiva, para
        o caso (diferente do acima) de "localhost" resolver para `::1` em
        algum ambiente onde o Docker so publica a porta em IPv4.

    Sob `spark-submit` a JVM ja esta no ar e ambas as opcoes sao ignoradas
    aqui — por isso use `scripts/run_consumer.sh`, que exporta
    `JAVA_TOOL_OPTIONS` (lido por qualquer JVM, inclusive sob spark-submit)
    antes de subir o processo. Ver "Erros comuns" no README.
    """
    driver_java_options = "-Djava.net.preferIPv4Stack=true -Duser.timezone=UTC"
    builder = (
        SparkSession.builder.appName("edb022-atividade8-consumer")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.jars.packages", maven_packages())
        .config("spark.driver.extraJavaOptions", driver_java_options)
        .config("spark.executor.extraJavaOptions", driver_java_options)
    )
    if not os.environ.get("SPARK_MASTER"):
        builder = builder.master("local[2]")
    else:
        builder = builder.master(os.environ["SPARK_MASTER"])
    return builder.getOrCreate()


def wait_for_postgres(max_retries: int = 10, retry_delay_s: float = 3.0) -> None:
    """Espera o Postgres aceitar conexoes antes de iniciar a consulta de
    streaming.

    Logo apos `docker compose up`, o container do Postgres pode levar
    alguns segundos para terminar de inicializar. Sem esta checagem, o
    primeiro micro-lote falha com `[FAILED_JDBC.CONNECTION] Couldn't
    connect to the database`, derrubando a consulta inteira — melhor
    esperar aqui, com logs claros, do que deixar o Spark descobrir isso
    no meio do processamento do primeiro lote.
    """
    ultimo_erro = None
    for tentativa in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(
                host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                user=JDBC_USER, password=JDBC_PASSWORD,
                connect_timeout=3,
            )
            conn.close()
            log_event(logger, logging.INFO, "postgres_pronto", tentativa=tentativa)
            return
        except psycopg2.OperationalError as exc:
            ultimo_erro = exc
            log_event(
                logger, logging.WARNING, "postgres_aguardando",
                tentativa=tentativa, max_tentativas=max_retries,
                host=DB_HOST, porta=DB_PORT, erro=str(exc).strip(),
            )
            if tentativa < max_retries:
                time.sleep(retry_delay_s)

    raise RuntimeError(
        f"Postgres em {DB_HOST}:{DB_PORT} nao respondeu apos {max_retries} tentativas. "
        "Confira se 'docker compose up -d' foi executado em docker/ e se DB_HOST/DB_PORT "
        "no .env batem com a porta publicada (padrao: 5433)."
    ) from ultimo_erro


def read_bancos(spark, max_retries: int = 5, retry_delay_s: float = 5.0):
    """Le a tabela de enriquecimento via JDBC (dados do Enquadramento Inicial).

    Tenta novamente algumas vezes antes de desistir: mesmo com
    `wait_for_postgres()` rodado no inicio, uma reinicializacao do
    container do Postgres no meio da execucao pode derrubar a conexao de
    um lote especifico.
    """
    ultimo_erro = None
    for tentativa in range(1, max_retries + 1):
        try:
            return (
                spark.read.format("jdbc")
                .option("url", JDBC_URL)
                .option("dbtable", "bancos")
                .option("user", JDBC_USER)
                .option("password", JDBC_PASSWORD)
                .option("driver", "org.postgresql.Driver")
                .load()
            )
        except Exception as exc:  # AnalysisException do Spark (erro Java encapsulado)
            ultimo_erro = exc
            log_event(
                logger, logging.WARNING, "bancos_conexao_falhou",
                tentativa=tentativa, max_tentativas=max_retries, erro=str(exc)[:300],
            )
            if tentativa < max_retries:
                time.sleep(retry_delay_s)

    raise ultimo_erro


def enrich(batch_df, bancos):
    """Enriquece o micro-lote em duas etapas.

    1. Juncao por raiz de CNPJ, quando as Reclamacoes trazem o campo
       preenchido (linhas do tipo "Banco/financeira").
    2. Fallback por nome normalizado, que cobre as linhas do tipo
       "Conglomerado", onde o CNPJ vem vazio.

    A coluna `origem_match` registra qual das duas chaves resolveu cada
    linha (ou `sem_correspondencia`), permitindo auditar a cobertura.
    """
    bancos = bancos.withColumn("cnpj_key", normalize_cnpj_udf(col("cnpj")))

    por_cnpj = (
        bancos.filter(col("cnpj_key").isNotNull())
        .dropDuplicates(["cnpj_key"])
        .select(
            col("cnpj_key"),
            col("cnpj").alias("banco_cnpj_c"),
            col("segmento").alias("banco_segmento_c"),
            col("nome").alias("banco_nome_c"),
        )
    )
    por_nome = bancos.dropDuplicates(["nome_normalizado"]).select(
        col("nome_normalizado"),
        col("cnpj").alias("banco_cnpj_n"),
        col("segmento").alias("banco_segmento_n"),
        col("nome").alias("banco_nome_n"),
    )

    enriched_df = (
        batch_df.withColumn("cnpj_key", normalize_cnpj_udf(col("cnpj_if")))
        .withColumn("nome_normalizado", normalize_nome_udf(col("instituicao_financeira")))
        .join(por_cnpj, on="cnpj_key", how="left")
        .join(por_nome, on="nome_normalizado", how="left")
        # Prioriza o casamento por CNPJ; cai para o nome quando ausente.
        .withColumn("banco_cnpj", coalesce(col("banco_cnpj_c"), col("banco_cnpj_n")))
        .withColumn("banco_segmento", coalesce(col("banco_segmento_c"), col("banco_segmento_n")))
        .withColumn("banco_nome", coalesce(col("banco_nome_c"), col("banco_nome_n")))
        .withColumn(
            "origem_match",
            when(col("banco_cnpj_c").isNotNull(), lit("cnpj"))
            .when(col("banco_cnpj_n").isNotNull(), lit("nome"))
            .otherwise(lit("sem_correspondencia")),
        )
        .drop(
            "banco_cnpj_c", "banco_segmento_c", "banco_nome_c",
            "banco_cnpj_n", "banco_segmento_n", "banco_nome_n",
        )
        .withColumn("processado_em", current_timestamp())
        .withColumn("dt", date_format(current_timestamp(), "yyyy-MM-dd"))
    )
    return enriched_df


def process_batch(spark, batch_df, batch_id):
    """Callback do foreachBatch: le a tabela `bancos`, enriquece e grava."""
    if batch_df.isEmpty():
        log_event(logger, logging.INFO, "lote_vazio", batch_id=batch_id)
        return

    inicio = time.monotonic()
    bancos = read_bancos(spark).cache()
    enriched_df = enrich(batch_df, bancos).cache()

    total = enriched_df.count()
    contagem_por_origem = {
        row["origem_match"]: row["count"]
        for row in enriched_df.groupBy("origem_match").count().collect()
    }
    enriquecidos = contagem_por_origem.get("cnpj", 0) + contagem_por_origem.get("nome", 0)

    enriched_df.write.mode("append").partitionBy("dt").json(OUTPUT_PATH)

    log_event(
        logger, logging.INFO, "lote_enriquecido",
        batch_id=batch_id,
        total_registros=total,
        com_banco_correspondente=enriquecidos,
        sem_correspondencia=contagem_por_origem.get("sem_correspondencia", 0),
        casados_por_cnpj=contagem_por_origem.get("cnpj", 0),
        casados_por_nome=contagem_por_origem.get("nome", 0),
        cobertura_pct=round(enriquecidos / total * 100, 1) if total else 0.0,
        duracao_s=round(time.monotonic() - inicio, 2),
        saida=OUTPUT_PATH,
    )

    enriched_df.unpersist()
    bancos.unpersist()


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(QueueProgressListener())

    modo_serial = TRIGGER_MODE in _MODOS_SERIAL
    log_event(
        logger, logging.INFO, "consumer_iniciado",
        topico=KAFKA_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        checkpoint=CHECKPOINT_PATH, saida=OUTPUT_PATH,
        starting_offsets=KAFKA_STARTING_OFFSETS,
        modo="serial (processa o disponivel e encerra)" if modo_serial else "streaming continuo (10s)",
    )

    wait_for_postgres()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .load()
    )

    parsed_stream = raw_stream.select(
        from_json(col("value").cast("string"), RECLAMACAO_SCHEMA).alias("data")
    ).select("data.*")

    writer = parsed_stream.writeStream.foreachBatch(
        lambda df, batch_id: process_batch(spark, df, batch_id)
    ).option("checkpointLocation", CHECKPOINT_PATH)

    if modo_serial:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
        log_event(logger, logging.INFO, "consumer_modo_serial_concluido")
        return

    query = writer.trigger(processingTime="10 seconds").start()
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        log_event(logger, logging.INFO, "consumer_interrompido_pelo_usuario")
        query.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("consumer_falhou")
        raise
