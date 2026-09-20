-- EDB022 - Atividade 8
-- Tabela de enriquecimento, carregada a partir de
-- data/bancos/EnquadramentoInicia_v2.tsv pelo script producer/load_bancos.py.
--
-- `nome_normalizado` guarda o nome da instituicao sem sufixos
-- ("- PRUDENCIAL", "(conglomerado)", "S/A") e sem pontuacao, permitindo o
-- casamento com o campo "Instituicao financeira" das Reclamacoes.

CREATE TABLE IF NOT EXISTS bancos (
    cnpj             VARCHAR(20) PRIMARY KEY,
    segmento         VARCHAR(10),
    nome             VARCHAR(250) NOT NULL,
    nome_normalizado VARCHAR(250) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bancos_nome_normalizado
    ON bancos (nome_normalizado);
