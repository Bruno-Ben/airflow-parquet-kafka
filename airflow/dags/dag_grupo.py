"""
DAG DA ATIVIDADE - GRUPO 14 (airflow/dags/dag_grupo.py)

Fluxo:
   aguarda_parquet (S3KeySensor)  ->  parquet_para_kafka (@task)  ->  confirma_kafka (PythonSensor)
"""
import io
import json
import os
from datetime import date, datetime
from decimal import Decimal

import pyarrow.parquet as pq
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sensors.python import PythonSensor

# ---------------------------------------------------------------- configuração do grupo
GRUPO = os.environ.get("GRUPO_ID", "14")
CONEXAO_S3 = "alarik_s3"                      # já criada pelo docker-compose (Admin > Connections)
BUCKET = "default"
PREFIXO_ENTRADA = "entrada/"
PREFIXO_PROCESSADOS = "processados/"
TOPICO = f"g{GRUPO}_parquet"                  # tópico do grupo: g14_parquet
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


# ---------------------------------------------------------------- funções de apoio
def criar_producer() -> KafkaProducer:
    """Devolve um kafka.KafkaProducer apontando para KAFKA."""
    return KafkaProducer(
        bootstrap_servers=KAFKA,
        acks="all",
        retries=3,
    )


def linhas_do_parquet(conteudo: bytes, tamanho_lote: int = 500):
    """Lê os bytes de um Parquet com PyArrow em lotes e devolve (yield) uma linha por vez como dict."""
    arquivo_parquet = pq.ParquetFile(io.BytesIO(conteudo))
    for lote in arquivo_parquet.iter_batches(batch_size=tamanho_lote):
        for linha in lote.to_pylist():
            yield linha


def _conversor_json(obj):
    """Converte Decimal e datetime/date para texto sem arredondar nem alterar valores."""
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    raise TypeError(f"Tipo {type(obj)} não é serializável para JSON")


def serializar(linha: dict) -> bytes:
    """Transforma o dict em JSON (bytes UTF-8) mantendo assinaturas e precisão."""
    return json.dumps(linha, default=_conversor_json, ensure_ascii=False).encode("utf-8")


def mover_para_processados(hook: S3Hook, chave: str) -> None:
    """Move entrada/x.parquet -> processados/x.parquet (copia e depois apaga a original)."""
    nome_arquivo = chave.split("/")[-1]
    chave_destino = f"{PREFIXO_PROCESSADOS}{nome_arquivo}"

    hook.copy_object(
        source_bucket_key=chave,
        dest_bucket_key=chave_destino,
        source_bucket_name=BUCKET,
        dest_bucket_name=BUCKET,
    )
    hook.delete_objects(bucket=BUCKET, keys=[chave])


def kafka_recebeu(esperado: int, **_) -> bool:
    """Retorna True quando o tópico já acumula pelo menos `esperado` mensagens."""
    if esperado <= 0:
        return False

    consumer = KafkaConsumer(bootstrap_servers=KAFKA)
    try:
        particoes = consumer.partitions_for_topic(TOPICO)
        if not particoes:
            return False

        tps = [TopicPartition(TOPICO, p) for p in particoes]
        inicio = consumer.beginning_offsets(tps)
        fim = consumer.end_offsets(tps)

        total_no_topico = sum(fim[tp] - inicio[tp] for tp in tps)
        print(f"[PythonSensor] Mensagens no tópico '{TOPICO}': {total_no_topico} (esperado neste lote >= {esperado})")
        return total_no_topico >= esperado
    finally:
        consumer.close()


# ---------------------------------------------------------------- a DAG
@dag(
    dag_id=f"parquet_para_kafka_g{GRUPO}",
    start_date=datetime(2026, 11, 1),
    schedule="@continuous",       # Mantém a DAG sempre de vigia esperando novos arquivos
    catchup=False,
    max_active_runs=1,            # Obrigatório com @continuous para ter apenas 1 execução ativa por vez
    tags=["atividade", f"grupo{GRUPO}"],
)
def parquet_para_kafka():

    aguarda_parquet = S3KeySensor(
        task_id="aguarda_parquet",
        bucket_name=BUCKET,
        bucket_key=f"{PREFIXO_ENTRADA}*.parquet",
        wildcard_match=True,
        aws_conn_id=CONEXAO_S3,
        mode="reschedule",        # Libera o worker slot entre as verificações
        poke_interval=10,         # Verifica o Alarik a cada 10 segundos
        timeout=300,              # Timeout de 5 minutos por ciclo
        soft_fail=True,           # Se der timeout sem arquivo, marca como skipped (não falha) e reinicia o ciclo
    )

    @task
    def parquet_para_kafka_task() -> int:
        """Lista os .parquet de entrada/, lê em lotes, publica no Kafka, dá flush e move para processados/."""
        hook = S3Hook(aws_conn_id=CONEXAO_S3)
        chaves = hook.list_keys(bucket_name=BUCKET, prefix=PREFIXO_ENTRADA) or []
        arquivos_parquet = [k for k in chaves if k.endswith(".parquet")]

        if not arquivos_parquet:
            print("Nenhum arquivo .parquet encontrado em entrada/.")
            return 0

        producer = criar_producer()
        total_mensagens = 0

        try:
            for chave in arquivos_parquet:
                print(f"Lendo arquivo S3: s3://{BUCKET}/{chave}")
                obj = hook.get_key(key=chave, bucket_name=BUCKET)
                conteudo = obj.get()["Body"].read()

                linhas_arquivo = 0
                for linha in linhas_do_parquet(conteudo, tamanho_lote=500):
                    payload = serializar(linha)
                    producer.send(TOPICO, value=payload)
                    linhas_arquivo += 1
                    total_mensagens += 1

                # Garante que todas as mensagens deste arquivo saíram para o broker antes de mover o arquivo!
                producer.flush()
                print(f"Publicadas {linhas_arquivo} linhas de {chave} no tópico {TOPICO}.")

                # Só move para processados/ após o flush ter sucesso (garante idempotência em caso de falha)
                mover_para_processados(hook, chave)
                print(f"Arquivo movido com sucesso: {chave} -> {PREFIXO_PROCESSADOS}")
        finally:
            producer.close()

        return total_mensagens

    total = parquet_para_kafka_task()

    confirma_kafka = PythonSensor(
        task_id="confirma_kafka",
        python_callable=kafka_recebeu,
        op_kwargs={"esperado": total},       # Recebe via XCom o total enviado pela task anterior
        poke_interval=5,
        timeout=120,
    )

    aguarda_parquet >> total >> confirma_kafka


parquet_para_kafka()