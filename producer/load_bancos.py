"""
EDB022 - Atividade 8 - carga da tabela de enriquecimento
Carrega o arquivo EnquadramentoInicia_v2.tsv (Segmento; CNPJ; Nome) na
tabela `bancos` do Postgres local, calculando tambem a coluna
`nome_normalizado`, usada pelo consumidor PySpark para o casamento com
as Reclamacoes.

Uso:
    python producer/load_bancos.py
    python producer/load_bancos.py --path /caminho/EnquadramentoInicia_v2.tsv
"""
import argparse
import os
import sys
from pathlib import Path

import pandas as pd
import psycopg2
import psycopg2.extras
from dotenv import load_dotenv

sys.path.append(str(Path(__file__).resolve().parents[1]))
from common.normalize import normalize_nome  # noqa: E402

load_dotenv()

DEFAULT_PATH = os.environ.get("BANCOS_FILE", "data/bancos/EnquadramentoInicia_v2.tsv")
DB_HOST = os.environ.get("DB_HOST", "127.0.0.1")  # ver nota em consumer/spark_consumer.py
DB_PORT = os.environ.get("DB_PORT", "5433")
DB_NAME = os.environ.get("DB_NAME", "case_dados")
DB_USER = os.environ.get("DB_USER", "postgres")
DB_PASSWORD = os.environ.get("DB_PASSWORD", "postgres")


def load_dataframe(path: str) -> pd.DataFrame:
    df = pd.read_csv(path, sep="\t", encoding="latin-1")
    df.columns = [c.strip().lower() for c in df.columns]  # segmento, cnpj, nome
    df["cnpj"] = df["cnpj"].astype(str).str.strip()
    df["nome"] = df["nome"].astype(str).str.strip()
    df["nome_normalizado"] = df["nome"].apply(normalize_nome)

    # O arquivo traz CNPJs repetidos com nomes distintos (ex.: variantes
    # "- PRUDENCIAL"). Mantemos a variante PRUDENCIAL como oficial.
    df["_prioridade"] = df["nome"].str.contains("PRUDENCIAL", case=False).astype(int)
    df = (
        df.sort_values("_prioridade", ascending=False)
        .drop_duplicates(subset=["cnpj"], keep="first")
        .drop(columns=["_prioridade"])
        .reset_index(drop=True)
    )
    return df


def main(path: str):
    df = load_dataframe(path)

    conn = psycopg2.connect(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD
    )
    try:
        with conn.cursor() as cur:
            rows = [
                (r["cnpj"], r["segmento"], r["nome"], r["nome_normalizado"])
                for r in df.to_dict(orient="records")
            ]
            psycopg2.extras.execute_values(
                cur,
                """
                INSERT INTO bancos (cnpj, segmento, nome, nome_normalizado)
                VALUES %s
                ON CONFLICT (cnpj) DO UPDATE
                SET segmento = EXCLUDED.segmento,
                    nome = EXCLUDED.nome,
                    nome_normalizado = EXCLUDED.nome_normalizado
                """,
                rows,
            )
        conn.commit()
        print(f"[load_bancos] {len(rows)} registros carregados a partir de {path}")
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default=DEFAULT_PATH)
    args = parser.parse_args()
    main(args.path)
