# Automação Airflow: Arquivos Parquet para Kafka

Fluxo automatizado no **Apache Airflow** que monitora uma pasta de entrada em armazenamento S3 (Alarik/MinIO), envia cada linha dos arquivos `.parquet` novos para um tópico no **Apache Kafka** e move os arquivos concluídos para uma pasta de processados.

## Etapas do fluxo (`airflow/dags/dag_grupo.py`)
1. **Monitoramento (`aguarda_parquet`):** fica observando a pasta `entrada/` esperando novos arquivos `.parquet`.
2. **Envio (`parquet_para_kafka_task`):** lê cada arquivo em lotes, converte cada linha para JSON, publica no Kafka e só move o arquivo para `processados/` depois de confirmar o envio.
3. **Confirmação (`confirma_kafka`):** verifica no tópico do Kafka se todas as mensagens do lote chegaram corretamente.

## Variáveis de ambiente opcionais
- `GRUPO_ID`: define o nome do tópico (`g<GRUPO_ID>_parquet`).
- `KAFKA_BOOTSTRAP`: endereço do broker Kafka (padrão `kafka:9092`).
