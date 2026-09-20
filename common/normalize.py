"""
EDB022 - Atividade 8 - utilidades compartilhadas de normalizacao.

Usado pelo producer (leitura dos CSVs de Reclamacoes), pelo load_bancos
(carga da tabela `bancos`) e pelo consumidor PySpark (casamento entre as
duas fontes).
"""
import re
import unicodedata

import pandas as pd

# Colunas do relatorio trimestral de Reclamacoes (Banco Central),
# mapeadas para chaves estaveis em snake_case.
COLUMN_MAP = {
    "Ano": "ano",
    "Trimestre": "trimestre",
    "Categoria": "categoria",
    "Tipo": "tipo",
    "CNPJ IF": "cnpj_if",
    "Instituição financeira": "instituicao_financeira",
    "Índice": "indice",
    "Quantidade de reclamações reguladas procedentes": "qtd_reclamacoes_reguladas_procedentes",
    "Quantidade de reclamações reguladas - outras": "qtd_reclamacoes_reguladas_outras",
    "Quantidade de reclamações não reguladas": "qtd_reclamacoes_nao_reguladas",
    "Quantidade total de reclamações": "qtd_total_reclamacoes",
}

# Sufixos/ruidos removidos antes de comparar nomes de instituicoes.
_SUFFIXES = [
    r"\(conglomerado\)",
    r"-\s*prudencial",
    r"\bs\s*/\s*a\b",
    r"\bs\.?\s*a\.?\b",
    r"\bltda\b",
    r"\bcfi\b",  # "Credito, Financiamento e Investimento" (ex.: "CREFISA S.A. CFI")
]

# Apelidos usados nas Reclamacoes que nao aparecem no Enquadramento Inicial.
_ALIASES = {
    "BB": "BANCO DO BRASIL",
    "CEF": "CAIXA ECONOMICA FEDERAL",
    "CAIXA": "CAIXA ECONOMICA FEDERAL",
    "BANCO BRADESCO": "BRADESCO",
    "ITAU UNIBANCO": "ITAU",
    "BANCO ITAU": "ITAU",
    "BANCO SANTANDER": "SANTANDER",
    "BANCO SAFRA": "SAFRA",
    "BANCO VOTORANTIM": "VOTORANTIM",
    "BANCO BMG": "BMG",
    "BANCO DAYCOVAL": "DAYCOVAL",
    "BANCO PAN": "PAN",
    "BANCO ORIGINAL": "ORIGINAL",
}


def _strip_accents(texto: str) -> str:
    """Remove acentos: "CAIXA ECONOMICA" nas duas fontes escreve-se de forma
    diferente ("ECONÔMICA" nas Reclamacoes, "ECONOMICA" em Bancos)."""
    decomposto = unicodedata.normalize("NFKD", texto)
    return "".join(ch for ch in decomposto if not unicodedata.combining(ch))


def normalize_nome(nome) -> str:
    """Normaliza nomes de instituicoes para permitir o casamento entre
    Reclamacoes (ex.: "BRADESCO (conglomerado)") e Bancos
    (ex.: "BRADESCO - PRUDENCIAL")."""
    if nome is None or (isinstance(nome, float) and pd.isna(nome)):
        return ""
    texto = _strip_accents(str(nome).strip().upper())
    for pattern in _SUFFIXES:
        texto = re.sub(pattern, " ", texto, flags=re.IGNORECASE)
    texto = re.sub(r"[^A-Z0-9 ]", " ", texto)
    texto = re.sub(r"\s+", " ", texto).strip()
    return _ALIASES.get(texto, texto)


def normalize_cnpj(valor) -> str | None:
    """Normaliza a raiz do CNPJ (8 digitos) para uso como chave de juncao.

    Nas Reclamacoes o campo vem com zero-padding ("03532415") e vazio (" ")
    para conglomerados; no Enquadramento Inicial vem sem zeros a esquerda
    ("360305") e o Banco do Brasil aparece com "0". Retorna None quando o
    valor nao representa um CNPJ utilizavel.
    """
    if valor is None or (isinstance(valor, float) and pd.isna(valor)):
        return None
    digitos = "".join(ch for ch in str(valor) if ch.isdigit())
    if not digitos:
        return None
    raiz = digitos[:8].zfill(8)
    return None if set(raiz) == {"0"} else raiz


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Renomeia as colunas do CSV de Reclamacoes para snake_case.

    As tres ultimas colunas ("Quantidade total de clientes - CCS e SCR",
    "Quantidade de clientes - CCS", "Quantidade de clientes - SCR") usam um
    travessao especial que varia conforme a exportacao do relatorio, por isso
    sao resolvidas por prefixo/sufixo em vez de igualdade exata.
    """
    df = df.rename(columns=lambda c: str(c).strip())
    rename_map = {orig.strip(): dest for orig, dest in COLUMN_MAP.items()}

    final_map = {}
    for col in df.columns:
        if col in rename_map:
            final_map[col] = rename_map[col]
        elif col.startswith("Quantidade total de clientes"):
            final_map[col] = "qtd_total_clientes_ccs_scr"
        elif col.startswith("Quantidade de clientes") and col.rstrip().endswith("CCS"):
            final_map[col] = "qtd_clientes_ccs"
        elif col.startswith("Quantidade de clientes") and col.rstrip().endswith("SCR"):
            final_map[col] = "qtd_clientes_scr"

    df = df.rename(columns=final_map)
    # Descarta a coluna vazia gerada pelo ";" no fim de cada linha do CSV.
    df = df.loc[:, [c for c in df.columns if not str(c).startswith("Unnamed:")]]
    return df
