"""
EDB022 - Atividade 8 - Produtor
Le os arquivos de Reclamacoes (relatorio trimestral do Banco Central)
gravados em disco local e publica cada registro como uma mensagem JSON
em um topico Kafka.

Formato de origem: CSV separado por ";", encoding Latin-1, com as colunas
Ano;Trimestre;Categoria;Tipo;CNPJ IF;Instituicao financeira;Indice;... .
As colunas sao renomeadas para snake_case por common.normalize.

A execucao e registrada em logs/producer.log (JSON lines) e no console,
via common.logging_config — ver README, secao "Sistema de logs".
"""
import json
import logging
import os
import sys
import time
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from kafka import KafkaProducer

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common.logging_config import get_logger, log_event  # noqa: E402
from common.normalize import normalize_columns  # noqa: E402

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "edb022.reclamacoes")
DATA_DIR = Path(os.environ.get("RECLAMACOES_DIR", "data/reclamacoes"))
SEND_INTERVAL_SECONDS = float(os.environ.get("SEND_INTERVAL_SECONDS", "0.05"))
DRY_RUN = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")

logger = get_logger("producer")


def read_input_files() -> pd.DataFrame:
    """Le todos os CSVs trimestrais do diretorio de entrada.

    Arquivos vazios sao ignorados: a propria base da disciplina inclui
    "2022_tri_02_nao_ha_dados.csv", sem conteudo.
    """
    frames = []
    for path in sorted(DATA_DIR.glob("*.csv")):
        if path.stat().st_size == 0:
            log_event(logger, logging.INFO, "arquivo_ignorado_vazio", arquivo=path.name)
            continue
        df = pd.read_csv(path, sep=";", encoding="latin-1")
        df = normalize_columns(df).dropna(how="all")
        df["arquivo_origem"] = path.name
        frames.append(df)
        log_event(logger, logging.INFO, "arquivo_lido", arquivo=path.name, registros=len(df))

    if not frames:
        raise FileNotFoundError(
            f"Nenhum CSV com conteudo encontrado em {DATA_DIR.resolve()}"
        )
    return pd.concat(frames, ignore_index=True)


def main():
    inicio = time.monotonic()
    log_event(
        logger, logging.INFO, "producer_iniciado",
        topico=KAFKA_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        diretorio_entrada=str(DATA_DIR), dry_run=DRY_RUN,
    )

    df = read_input_files()
    df = df.where(pd.notnull(df), None)
    records = df.to_dict(orient="records")
    log_event(logger, logging.INFO, "carga_concluida", total_registros=len(records))

    if DRY_RUN:
        for rec in records[:3]:
            print(json.dumps(rec, default=str, ensure_ascii=False))
        log_event(
            logger, logging.INFO, "dry_run_concluido",
            total_registros=len(records), enviado=False,
        )
        return

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )

    sent = 0
    proxima_marca = 100
    for record in records:
        producer.send(KAFKA_TOPIC, value=record)
        sent += 1
        if sent >= proxima_marca:
            log_event(
                logger, logging.INFO, "progresso_envio",
                enviadas=sent, total=len(records),
                percentual=round(sent / len(records) * 100, 1),
            )
            proxima_marca += 100
        time.sleep(SEND_INTERVAL_SECONDS)

    producer.flush()
    producer.close()

    duracao_s = round(time.monotonic() - inicio, 2)
    log_event(
        logger, logging.INFO, "producer_finalizado",
        total_enviado=sent, topico=KAFKA_TOPIC, duracao_s=duracao_s,
        vazao_msg_s=round(sent / duracao_s, 1) if duracao_s > 0 else None,
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("producer_falhou")
        raise
