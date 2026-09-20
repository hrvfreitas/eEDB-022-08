"""
EDB022 - Atividade 8 - visibilidade da fila Kafka.

O Structured Streaming ja expoe, oficialmente, o progresso de cada
micro-lote via `StreamingQueryListener` — incluindo o `startOffset` e o
`endOffset` lidos do Kafka por particao. Isso e mais confiavel do que ler
o checkpoint na mao (formato interno, pode mudar entre versoes do Spark).

Este listener transforma cada `QueryProgressEvent` em um evento de log
estruturado (`fila_progresso`), mostrando quantas mensagens o consumidor
leu da fila em cada lote e a que offset ele chegou por particao.

NOTA: `mensagens_lidas_do_kafka` e calculado por nos a partir do delta de
offset (`endOffset - startOffset`), e nao a partir do campo
`SourceProgress.numInputRows` do proprio Spark. Em testes, esse campo veio
consistentemente 1 unidade acima do numero real de linhas processadas em
TODO micro-lote (confirmado batendo com `total_registros` do
`consumer.log` e com a soma total enviada pelo produtor). O delta de
offset e o dado bruto (nao uma metrica agregada) e e o que efetivamente
bate com o que foi processado — por isso ele e a fonte de verdade aqui.
"""
import json
import logging

from pyspark.sql.streaming import StreamingQueryListener

from common.logging_config import get_logger, log_event

logger = get_logger("queue")


def _parse_offset(offset_json: str | None) -> dict:
    """`startOffset`/`endOffset` vem como uma string JSON, ex.:
    '{"edb022.reclamacoes":{"0":120}}'. Retorna o dict de particao->offset
    da primeira (e, neste projeto, unica) fonte Kafka."""
    if not offset_json:
        return {}
    try:
        parsed = json.loads(offset_json)
    except (TypeError, json.JSONDecodeError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    for _topic, partitions in parsed.items():
        return partitions
    return {}


class QueueProgressListener(StreamingQueryListener):
    """Loga inicio, progresso (por micro-lote) e termino da consulta de
    streaming, com foco no que aconteceu do lado da fila Kafka."""

    def onQueryStarted(self, event):
        log_event(
            logger, logging.INFO, "fila_consulta_iniciada",
            query_id=str(event.id), nome=event.name,
        )

    def onQueryProgress(self, event):
        progress = event.progress
        sources = progress.sources or []
        fonte = sources[0] if sources else None

        offsets_inicio = _parse_offset(fonte.startOffset) if fonte else {}
        offsets_fim = _parse_offset(fonte.endOffset) if fonte else {}
        lidas_por_particao = {
            p: offsets_fim.get(p, 0) - offsets_inicio.get(p, 0) for p in offsets_fim
        }

        log_event(
            logger, logging.INFO, "fila_progresso",
            batch_id=progress.batchId,
            mensagens_lidas_do_kafka=sum(lidas_por_particao.values()),
            linhas_por_segundo=round(progress.inputRowsPerSecond or 0, 2),
            duracao_lote_ms=progress.durationMs.get("triggerExecution"),
            offset_inicio=offsets_inicio,
            offset_fim=offsets_fim,
            mensagens_por_particao=lidas_por_particao,
        )

    def onQueryTerminated(self, event):
        if event.exception:
            log_event(
                logger, logging.ERROR, "fila_consulta_encerrada_com_erro",
                query_id=str(event.id), erro=event.exception,
            )
        else:
            log_event(logger, logging.INFO, "fila_consulta_encerrada", query_id=str(event.id))

    def onQueryIdle(self, event):  # disponivel a partir do Spark 3.5
        log_event(logger, logging.DEBUG, "fila_ociosa", query_id=str(event.id))
