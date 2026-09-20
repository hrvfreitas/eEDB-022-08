# EDB022 — Atividade 8: Pipeline Streaming com PySpark e Kafka

Disciplina **eEDB-011 — Ingestão de Dados** (PECE / Escola Politécnica da USP)
Prof. Leandro Mendes Ferreira
Alunos
Antonio Daniel de Souza Linhares 
Yuri Alexandre Barbosa Rodrigues 
Hercules Ramos Veloso de Freitas

## Objetivo

Reproduzir localmente o pipeline de streaming da Atividade 7, substituindo os
serviços gerenciados da AWS por equivalentes locais:

| Papel | Atividade 7 (AWS) | Atividade 8 (Local) |
|---|---|---|
| Produtor | AWS Lambda | Script Python |
| Fila | AWS SQS | Apache Kafka (via Docker) |
| Consumidor / Enriquecedor | AWS Lambda + SQL | Job PySpark (Structured Streaming) + SQL |
| Armazenamento final | AWS S3 | Diretório no disco local |

```
 Produtor              Kafka             Consumidor (PySpark Structured Streaming)
┌────────────┐    ┌────────────┐    ┌───────────────────────────────────┐
│ Arquivos   │───▶│  Kafka     │───▶│ Structured Streaming + consulta   │──▶ ./output
│ locais     │    │  (tópico)  │    │ SQL (Bancos) para enriquecimento  │   (junção)
└────────────┘    └────────────┘    └───────────────────────────────────┘
```

## Dados utilizados

O repositório já inclui a **base completa** fornecida pela disciplina (são
arquivos pequenos, ~260 KB no total):

| Fonte | Local no repositório | Formato | Registros |
|---|---|---|---|
| **Reclamações** | `data/reclamacoes/*.csv` (7 trimestres, 2021–2022) | CSV `;`, Latin-1 | 918 |
| **Bancos** | `data/bancos/EnquadramentoInicia_v2.tsv` | TSV, Latin-1 | 1.459 |

> O arquivo `2022_tri_02_nao_ha_dados.csv` da base original está vazio e por
> isso não foi incluído; o produtor também ignora arquivos vazios em tempo
> de execução.

Colunas de **Reclamações** (renomeadas para `snake_case` por `common/normalize.py`):

```
Ano;Trimestre;Categoria;Tipo;CNPJ IF;Instituição financeira;Índice;
Quantidade de reclamações reguladas procedentes;
Quantidade de reclamações reguladas - outras;
Quantidade de reclamações não reguladas;
Quantidade total de reclamações;
Quantidade total de clientes – CCS e SCR;
Quantidade de clientes – CCS;
Quantidade de clientes – SCR;
```

Colunas de **Bancos**: `Segmento`, `CNPJ`, `Nome` — por exemplo
`S1  60746948  BRADESCO - PRUDENCIAL`.

## Como as duas fontes são casadas

As fontes nomeiam as instituições de formas diferentes, então o enriquecimento
é feito em **duas etapas** (`consumer/spark_consumer.py::enrich`):

1. **Por raiz de CNPJ** — usado nas linhas do tipo `Banco/financeira`, que
   trazem o campo `CNPJ IF` preenchido. Os valores são normalizados para 8
   dígitos (as Reclamações usam zero-padding, `"03532415"`; o Enquadramento
   Inicial não, `"360305"`), e CNPJs inválidos como `"0"` são descartados para
   não gerarem casamentos falsos.
2. **Fallback por nome normalizado** — cobre as linhas do tipo `Conglomerado`,
   onde o CNPJ vem vazio. A normalização remove acentos (`CAIXA ECONÔMICA` →
   `CAIXA ECONOMICA`), sufixos (`(conglomerado)`, `- PRUDENCIAL`, `S/A`, `CFI`)
   e pontuação, além de resolver apelidos (`BB` → `BANCO DO BRASIL`).

Cada linha de saída traz a coluna **`origem_match`** (`cnpj`, `nome` ou
`sem_correspondencia`), permitindo auditar a cobertura da junção.

### Cobertura obtida com a base completa

| `origem_match` | Registros | % |
|---|---|---|
| `cnpj` | 321 | 35,0% |
| `nome` | 303 | 33,0% |
| `sem_correspondencia` | 294 | 32,0% |
| **Total** | **918** | **100%** |

Os 32% sem correspondência **não são falha da normalização**: são instituições
que simplesmente não constam do Enquadramento Inicial — sobretudo fintechs e
instituições de pagamento (AGIBANK, C6 Bank, Banco Digio, Genial, Cielo, BPP,
Celcoin, Asaas…). Elas seguem no resultado com `banco_*` nulo e
`origem_match = "sem_correspondencia"`, em vez de serem descartadas.

## Estrutura do repositório

```
edb022-atividade8-streaming-kafka/
├── common/
│   ├── normalize.py           # normalização de colunas, nomes e CNPJ (compartilhado)
│   ├── spark_packages.py      # resolve o conector Kafka certo p/ a versão de Spark/Scala
│   ├── logging_config.py      # logs estruturados (console + JSON lines) usados por todo o repo
│   └── queue_listener.py      # StreamingQueryListener: expõe offsets/throughput reais do Kafka
├── docker/
│   ├── docker-compose.yml     # Kafka + Zookeeper + Postgres (local) + kafka-init
│   └── init-db/               # DDL da tabela `bancos`
├── producer/
│   ├── producer.py            # lê os CSVs de Reclamações e publica no tópico Kafka
│   └── load_bancos.py         # carrega o Enquadramento Inicial na tabela `bancos`
├── consumer/
│   └── spark_consumer.py      # PySpark Structured Streaming: consome, enriquece e grava
├── scripts/
│   ├── run_consumer.sh        # spark-submit com as dependências Maven corretas
│   ├── create_topic.sh        # (re)cria o tópico Kafka manualmente, se necessário
│   └── reset_kafka.sh         # recria os containers do zero (down + up) — ver "Erros comuns"
├── data/
│   ├── reclamacoes/           # 7 CSVs trimestrais (base completa)
│   └── bancos/                # EnquadramentoInicia_v2.tsv (base completa)
├── output/                    # saída do Consumidor (gerado em tempo de execução)
├── logs/                      # producer.log, consumer.log, queue.log (gerados em tempo de execução)
├── requirements.txt
├── .env.example
└── README.md
```

## Pré-requisitos

- Docker e Docker Compose
- Python 3.11+ e Java 11+
- Apache Spark 3.5 (ou `pip install pyspark`)
- Pacotes `spark-sql-kafka-0-10` e `postgresql` (baixados via `--packages` no submit)

## 1. Subir a infraestrutura local (Kafka + Postgres)

```bash
cd docker
docker compose up -d
```

Sobe **Zookeeper**, **Kafka** (porta `9092`) e **PostgreSQL** (porta `5433`, já
com a tabela `bancos` criada). Um quarto serviço, **`kafka-init`**, roda uma
única vez, espera o broker ficar pronto e cria explicitamente o tópico
`edb022.reclamacoes` — depois disso ele encerra sozinho (`exit 0`, é esperado
ver o container parado em `docker ps -a`).

Isso existe porque o Structured Streaming do Spark descobre offsets via
`AdminClient`, cujo `describeTopics()` **não** aciona a auto-criação de
tópicos do broker (mesmo com `auto.create.topics.enable=true`). Sem o
`kafka-init`, rodar o consumidor antes de qualquer mensagem ter sido
publicada falha com `UnknownTopicOrPartitionException` — ver "Erros comuns"
no fim deste README.

Se precisar recriar o tópico manualmente (por exemplo, após reiniciar só o
container do Kafka):

```bash
./scripts/create_topic.sh
```

## 2. Instalar dependências e configurar

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

## 3. Carregar a tabela de enriquecimento

```bash
python producer/load_bancos.py
```

## 4. Rodar o Consumidor (PySpark Structured Streaming)

Suba o consumidor **antes** do produtor (ele lê a partir de `startingOffsets=latest`).

```bash
./scripts/run_consumer.sh
```

O script resolve sozinho as coordenadas Maven do conector Kafka a partir da
versão de Spark e Scala instalada — **não fixe as versões na mão** (veja
"Conector Kafka e versão do Scala" abaixo). Para conferir o que será baixado:

```bash
python -m common.spark_packages
# org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,org.postgresql:postgresql:42.7.3
```

Também é possível rodar direto com `python`, sem `spark-submit` — nesse caso o
próprio `build_spark_session()` declara as dependências:

```bash
python consumer/spark_consumer.py
```

### Modo streaming (padrão) vs. modo serial

Por padrão o consumidor roda em **modo streaming**: fica no ar
indefinidamente, processando um micro-lote a cada 10 segundos, até você
apertar `Ctrl+C`. Para testes e depuração, às vezes é mais prático um
**modo serial**: processa tudo que já está disponível no tópico agora e
encerra sozinho, sem precisar interromper manualmente.

```bash
# modo streaming (padrão) — fica escutando indefinidamente
./scripts/run_consumer.sh

# modo serial — processa o que já está no tópico e encerra sozinho
TRIGGER_MODE=once ./scripts/run_consumer.sh
```

No modo serial, o consumidor ainda respeita o checkpoint existente (só
reprocessa o que ainda não foi lido). Para reler o histórico completo do
tópico do zero, combine com `KAFKA_STARTING_OFFSETS=earliest` **e** apague
o checkpoint anterior (senão o checkpoint vence e nada de novo é lido):

```bash
rm -rf output/_checkpoints
KAFKA_STARTING_OFFSETS=earliest TRIGGER_MODE=once ./scripts/run_consumer.sh
```

## 5. Rodar o Produtor

```bash
python producer/producer.py

# validar a leitura dos CSVs sem precisar do Kafka no ar:
DRY_RUN=1 python producer/producer.py
```

A cada micro-lote (10s), o consumidor imprime quantos registros foram gravados
e quantos encontraram banco correspondente, e escreve o resultado em
`output/reclamacoes_bancos/dt=YYYY-MM-DD/`.

## 6. Encerrar

```bash
cd docker && docker compose down -v
```


## Sistema de logs

Todos os componentes (`producer`, `consumer`, e o listener da fila) usam
`common/logging_config.py` e escrevem, ao mesmo tempo:

- **console** — texto legível, para acompanhar a execução ao vivo;
- **`logs/<componente>.log`** — uma linha de JSON por evento, com rotação
  automática (2 MB por arquivo, 3 arquivos de histórico), fácil de filtrar
  com `jq`, `grep` ou carregar num DataFrame depois.

Há três arquivos de log, cada um olhando o pipeline de um ângulo diferente:

| Arquivo | Escrito por | O que mostra |
|---|---|---|
| `logs/producer.log` | `producer/producer.py` | arquivos lidos, progresso do envio (a cada 100 mensagens), total enviado e vazão (msg/s) |
| `logs/queue.log` | `common/queue_listener.py` (via `StreamingQueryListener` do Spark) | **execução real da fila**: por micro-lote, quantas mensagens foram lidas do Kafka, o offset de início/fim por partição e a taxa de linhas/segundo |
| `logs/consumer.log` | `consumer/spark_consumer.py` | resultado do enriquecimento de cada lote: total, quantos casaram por CNPJ/por nome, cobertura (%) e duração |

### Exemplo — `logs/producer.log`

```json
{"timestamp": "2026-09-18T20:03:33.007Z", "level": "INFO", "component": "producer", "message": "progresso_envio", "enviadas": 400, "total": 918, "percentual": 43.6}
{"timestamp": "2026-09-18T20:03:41.201Z", "level": "INFO", "component": "producer", "message": "producer_finalizado", "total_enviado": 918, "topico": "edb022.reclamacoes", "duracao_s": 45.9, "vazao_msg_s": 20.0}
```

### Exemplo — `logs/queue.log` (execução da fila)

Isto é o que "mostra a fila em execução": o `StreamingQueryListener` do
próprio Spark expõe, por micro-lote, o offset do Kafka antes e depois da
leitura — não é uma estimativa, é o dado oficial do progresso da consulta
(`StreamingQuery.lastProgress`).

```json
{"timestamp": "2026-09-18T20:05:10.442Z", "level": "INFO", "component": "queue", "message": "fila_progresso", "batch_id": 3, "mensagens_lidas_do_kafka": 150, "linhas_por_segundo": 15.2, "duracao_lote_ms": 9870, "offset_inicio": {"0": 450}, "offset_fim": {"0": 600}, "mensagens_por_particao": {"0": 150}}
```

### Exemplo — `logs/consumer.log` (resultado do enriquecimento)

```json
{"timestamp": "2026-09-18T20:05:10.610Z", "level": "INFO", "component": "consumer", "message": "lote_enriquecido", "batch_id": 3, "total_registros": 150, "com_banco_correspondente": 102, "sem_correspondencia": 48, "casados_por_cnpj": 55, "casados_por_nome": 47, "cobertura_pct": 68.0, "duracao_s": 3.41, "saida": "output/reclamacoes_bancos"}
```

### Acompanhando ao vivo

```bash
# ver os três logs juntos, em ordem cronológica
tail -f logs/*.log

# só o que a fila está fazendo (offsets, throughput)
tail -f logs/queue.log | jq .

# só os totais de cada lote do produtor
grep progresso_envio logs/producer.log | jq '{enviadas, total, percentual}'
```

Para logs mais detalhados (ex.: eventos de fila ociosa), defina
`LOG_LEVEL=DEBUG` no `.env` antes de rodar.

## Erros comuns

### `NodeExistsException` — Kafka não sobe, registro órfão no Zookeeper

```
org.apache.zookeeper.KeeperException$NodeExistsException: KeeperErrorCode = NodeExists
    at kafka.zk.KafkaZkClient.registerBroker(KafkaZkClient.scala:106)
ERROR [KafkaServer id=1] Fatal error during KafkaServer startup. Prepare to shutdown
```

O container do Kafka sobe e morre imediatamente com esse erro. `docker
compose ps` normalmente mostra `kafka` como `Exited`, enquanto
`kafka-init` fica preso em "Up" por vários minutos — ele está num laço
esperando um broker que nunca vai responder (`until kafka-topics ...
--list; do sleep 2; done`).

**Causa:** o Kafka foi encerrado de forma não-limpa (reboot da máquina,
`docker kill`, Docker Desktop reiniciado abruptamente) e não teve chance
de se desregistrar do Zookeeper (`/brokers/ids/1`) antes de sumir. Na
próxima subida, o Zookeeper ainda tem esse registro efêmero de uma sessão
antiga, e recusa o novo registro do broker.

**Correção:** recriar os containers do zero, não apenas reiniciá-los —
`docker compose restart`/`up -d` reaproveita os containers existentes (e
o estado órfão junto).

```bash
./scripts/reset_kafka.sh
```

Isso equivale a `docker compose down && docker compose up -d` na pasta
`docker/`. É seguro: o Postgres tem volume nomeado (`pgdata_atv8`), então
a tabela `bancos` sobrevive; Zookeeper e Kafka são propositalmente
efêmeros (sem volume), então sobem limpos. O `kafka-init` recria o tópico
sozinho assim que o broker fica saudável.

### `FAILED_JDBC.CONNECTION` — causa raiz: timezone da JVM

```
org.postgresql.util.PSQLException: FATAL: invalid value for parameter "TimeZone": "Brazil/East"
```

O Spark SQL redige a mensagem original desse erro (`Failed JDBC
jdbc:postgresql:*********(redacted)`) atrás do rótulo genérico
`[FAILED_JDBC.CONNECTION]`, escondendo a causa real. Depurar isso exigiu
contornar a camada de erro do Spark SQL e chamar `java.sql.DriverManager`
diretamente (via `spark._jvm`, registrando o driver com o
`DriverRegistry` do próprio Spark) para expor a exceção Java crua — foi
assim que a mensagem acima apareceu.

**O que acontece:** o driver `pgjdbc` envia o timezone padrão da JVM como
parâmetro de *startup* da conexão (antes até da autenticação). Se esse
timezone for um alias legado — `Brazil/East`, em vez do nome IANA atual
`America/Sao_Paulo` — e a imagem do Postgres no Docker (baseada em Debian
slim) não tiver esse alias no catálogo dela, o servidor recusa a conexão
imediatamente com `FATAL: invalid value for parameter "TimeZone"`.

Isso explica por que `psql` e `psycopg2` (usados em `wait_for_postgres()`
e no `psql` de teste manual) sempre funcionaram: nenhum dos dois manda o
timezone do cliente como parâmetro de conexão — quem faz isso é
especificamente o `pgjdbc`. Por isso também nenhuma das hipóteses
anteriores (Postgres ainda subindo, IPv4 vs IPv6, `.env` desatualizado)
explicava o sintoma: elas descreviam problemas de rede, e o problema real
nunca foi de rede.

**A correção:** força-se o timezone da JVM para `UTC` — reconhecido por
qualquer instalação Postgres, eliminando a dependência do timezone
configurado no sistema operacional. Isso já está em dois lugares:

- `scripts/run_consumer.sh` exporta `JAVA_TOOL_OPTIONS` com
  `-Duser.timezone=UTC` (junto com `-Djava.net.preferIPv4Stack=true`,
  mantido como defesa adicional, inofensiva) antes de chamar
  `spark-submit`. `JAVA_TOOL_OPTIONS` é lido pela própria JVM, não pelo
  Spark — funciona também rodando `python consumer/spark_consumer.py`
  direto.
- `build_spark_session()` aplica as mesmas opções via
  `spark.driver.extraJavaOptions`/`spark.executor.extraJavaOptions`, para
  quem não usa `run_consumer.sh`.

Se por algum motivo você continuar vendo esse erro específico (com outro
nome de timezone na mensagem), o problema é o mesmo: o timezone padrão da
sua máquina não existe no catálogo do Postgres. Confirme rodando:

```bash
python3 -c "import time; print(time.tzname)"
```

E, se quiser corrigir também no nível do sistema operacional (não apenas
na JVM), troque para o nome IANA atual — em Linux com `systemd`:

```bash
timedatectl set-timezone America/Sao_Paulo
```

### `UnknownTopicOrPartitionException` — tópico ainda não existe

```
org.apache.kafka.common.errors.UnknownTopicOrPartitionException:
This server does not host this topic-partition.
    at org.apache.spark.sql.kafka010.KafkaOffsetReaderAdmin.fetchLatestOffsets
```

Acontece quando o consumidor sobe e o tópico `edb022.reclamacoes` ainda não
existe no broker — tipicamente na primeira execução, antes de qualquer
mensagem ter sido publicada. A causa não é falta de permissão nem o broker
fora do ar (ele responde normalmente às tentativas 1, 2 e 3 do log, só que
com esse erro específico): é que o Structured Streaming usa o `AdminClient`
para descobrir offsets, e esse caminho **não acaciona** a auto-criação de
tópicos do broker, mesmo com `auto.create.topics.enable=true` — diferente do
que acontece quando um produtor publica a primeira mensagem.

A correção é garantir que o tópico exista antes de o consumidor tentar lê-lo.
Este repositório já resolve isso com o serviço `kafka-init` no
`docker-compose.yml` (passo 1), que cria o tópico assim que o broker sobe. Se
ainda assim o erro aparecer (por exemplo, o container do Kafka foi reiniciado
sem recriar o `kafka-init`), rode:

```bash
./scripts/create_topic.sh
```

e só então inicie o consumidor.

### Conector Kafka e versão do Scala

O conector é publicado por versão de Spark **e** de Scala:
`spark-sql-kafka-0-10_<scala>:<spark>`. Misturar as duas coisas quebra em
tempo de execução com:

```
java.lang.NoSuchMethodError: 'scala.collection.mutable.WrappedArray
scala.Predef$.wrapRefArray(java.lang.Object[])'
    at org.apache.spark.sql.kafka010.KafkaSourceProvider$.<init>
```

Isso acontece porque `Predef.wrapRefArray` devolve `WrappedArray` no Scala 2.12
e `ArraySeq` no Scala 2.13 — um jar `_2.12` carregado numa distribuição Spark
compilada com 2.13 não encontra o método.

| PySpark instalado | Scala embarcado | Artefato correto |
|---|---|---|
| 3.x | 2.12 | `spark-sql-kafka-0-10_2.12:<versão do Spark>` |
| 4.x | 2.13 | `spark-sql-kafka-0-10_2.13:<versão do Spark>` |

A versão do conector deve ser **igual** à do Spark (`pyspark.__version__`), não
uma versão anterior. `common/spark_packages.py` lê ambas da instalação e monta
a string — por isso o comando do passo 4 não traz versões fixas. O driver JDBC
do Postgres é Java puro e não depende da versão do Scala.

## Notas de implementação

- O enriquecimento usa `foreachBatch`, permitindo executar uma consulta JDBC
  comum (não streaming) ao Postgres a cada micro-lote vindo do Kafka.
- A lógica de junção está isolada na função `enrich(batch_df, bancos)`, que não
  depende de Kafka nem de JDBC — o que permite testá-la diretamente com
  `spark.createDataFrame` a partir dos CSVs.
- Os dados de saída seguem o mesmo contrato de campos da Atividade 7, para
  permitir comparação direta entre as duas implementações.
- A visibilidade da fila (`logs/queue.log`) usa o `StreamingQueryListener`
  oficial do Spark, não uma leitura manual do checkpoint: o formato interno
  do checkpoint é implementação, não contrato público, e pode mudar entre
  versões do Spark.
- `mensagens_lidas_do_kafka` em `logs/queue.log` é calculado por nós a partir
  do delta de offset, não do campo `numInputRows` que o Spark reporta para a
  fonte Kafka — esse campo veio consistentemente 1 unidade acima do valor
  real em testes, e o delta de offset é o que bate com o número de linhas
  efetivamente processadas.
- O consumidor espera o Postgres ficar pronto antes de iniciar a consulta de
  streaming (`wait_for_postgres()`) e tenta novamente a leitura da tabela
  `bancos` se a conexão cair no meio da execução (`read_bancos()`) — útil
  para corridas de inicialização reais, mas não resolve sozinho o erro de
  timezone da JVM descrito em "Erros comuns" (esse é determinístico, não
  transitório — tentar de novo não ajuda, só corrigir o timezone ajuda).
- O Spark SQL redige as mensagens de erro de conexão JDBC
  (`[FAILED_JDBC.CONNECTION]`), escondendo a exceção Java real. Para
  depurar isso de verdade, é preciso chamar `java.sql.DriverManager`
  diretamente via `spark._jvm` (registrando o driver com o
  `DriverRegistry` do Spark primeiro) — foi assim que descobrimos que a
  causa real era `FATAL: invalid value for parameter "TimeZone"`, não um
  problema de rede.

## Autores

Antonio Daniel de Souza Linhares · Yuri Alexandre Barbosa Rodrigues · Hercules Ramos Veloso de Freitas
