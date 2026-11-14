## Container Docker com [Apache Airflow 2.8.1](https://hub.docker.com/layers/apache/airflow/2.8.1/)

### Airflow UI: http://localhost:8086

    username: admin
    password: admin

##### Adicionada comunicação com o container [bigdata_docker](https://github.com/fahadkalil/bigdata_docker) no ``docker-compose.yml``:

    networks:
      bigdata_docker_network:
        external: true
        name: bigdata_docker_default    


# Grupo 14: Parquet → Alarik → Airflow → Kafka

## Integrantes

| Nome | Matrícula |
|---|---|
| Bruno Benetti | 1119662 |


## Como rodar

1. Subir as stacks na ordem correta para criação da rede compartilhada (`bigdata_docker_default`):

```bash
# 1. Subir Kafka e Kafbat UI
cd bigdata_docker && git pull && docker compose up -d --pull=always kafka kafbat-ui

# 2. Subir o Data Lake (Alarik S3)
cd ../bigdata_datalake_docker && git pull && docker compose up -d --pull=always --force-recreate

# 3. Configurar variáveis de ambiente do Grupo 14 no Airflow
cd ../bigdata_airflow && git pull
cp atividade/.env.exemplo .env

Editar o arquivo .env na raiz de bigdata_airflow definindo o GRUPO_ID=14 
e a respectiva CHAVE_GRUPO (fornecida na folha de credenciais):

GRUPO_ID=14
CHAVE_GRUPO=<SUA_CHAVE_AQUI>

Subir os contêineres do Airflow recriando-os para carregar o .env:
docker compose pull
docker compose up -d --force-recreate

Acessar a interface do Airflow em http://localhost:8086 (admin / admin),
 localizar a DAG parquet_para_kafka_g14 e ativar a chave (unpause).

Gerar um arquivo Parquet de teste do Grupo 14 e enviá-lo automaticamente 
para s3://default/entrada/ no Alarik:

# Lote 1 (padrão: 1000 linhas)
docker compose exec airflow-scheduler python /opt/airflow/atividade/gerar_parquet.py --upload

# Lote adicional para teste/gravação de evidência (ex.: lote 3 com 300 linhas)
docker compose exec airflow-scheduler python /opt/airflow/atividade/gerar_parquet.py
 --lote 3 --linhas 300 --upload

Após a execução das tarefas da DAG ficar verde, exportar a amostra validada do tópico Kafka:

docker compose exec airflow-scheduler python /opt/airflow/atividade/exportar_amostra.py

## O que a DAG faz

A DAG parquet_para_kafka_g14 monitora continuamente o bucket default do Alarik (S3)
 aguardando a chegada de arquivos .parquet no caminho entrada/. Assim que um arquivo
  é detectado pelo sensor aguarda_parquet, a task parquet_para_kafka_task faz o
   download do conteúdo em memória, lê os registros em lotes com PyArrow e publica
   cada linha serializada em JSON no tópico Kafka g14_parquet. Após garantir o envio
    de todas as mensagens com producer.flush(), o arquivo original é copiado para
     processados/ e removido de entrada/. Por fim, o sensor confirma_kafka valida
      junto ao broker Kafka se o total de mensagens produzidas realmente encontra-se 
      disponível nas partições do tópico g14_parquet.


## Decisões e justificativas

- **S3KeySensor:** mode="reschedule", poke_interval=10, timeout=300, soft_fail=True
e wildcard_match=True (entrada/*.parquet). Por quê? O mode="reschedule" libera o 
worker slot entre uma verificação e outra, evitando travar recursos do Airflow 
enquanto aguarda novos arquivos. O poke_interval=10 garante detecção rápida (10s) 
sem sobrecarregar o Alarik. Já o timeout=300 combinado com soft_fail=True faz com que,
 caso não chegue arquivo em 5 minutos, a tarefa seja marcada como skipped (em vez de
  falha crítica), permitindo que o próximo ciclo inicie de forma limpa.


- **Agendamento (`schedule`):** Agendamento (schedule): schedule="@continuous" 
com max_active_runs=1. Por quê? Mantém a DAG permanentemente de vigia como um
 serviço contínuo de ingestão, disparando uma nova execução assim que a anterior
  termina, enquanto max_active_runs=1 impede condições de corrida (duas execuções 
  simultâneas tentando ler e mover o mesmo arquivo em entrada/).


- **Leitura com PyArrow:** batch_size=500 via ParquetFile.iter_batches(batch_size=500) 
e gerador (yield). Por quê? Evita carregar arquivos Parquet inteiros na memória RAM
 do worker de uma só vez. Processar lotes de 500 linhas mantém o consumo de memória
  constante e previsível mesmo se o volume de linhas crescer.
  

- **Serialização:** Função customizada no parâmetro default do json.dumps(..., ensure_ascii=False).
 Por quê? O módulo json padrão do Python lança TypeError ao encontrar objetos Decimal
  (coluna valor) e datetime (coluna criado_em). Convertemos Decimal diretamente com
   str(obj) (preservando as casas decimais exatas sem arredondamento de ponto flutuante)
    e datetime com .isoformat(), garantindo que a assinatura criptográfica de cada linha
     permaneça intacta.

- **Idempotência:** O arquivo só é movido de entrada/ para processados/ depois que 
todas as linhas foram enviadas e o producer.flush() confirmou a entrega ao broker Kafka.
 Por quê? Isso evita que o S3KeySensor reprocesse o mesmo arquivo nas execuções seguintes.
  Caso a task falhe no meio da leitura ou da publicação no Kafka, o arquivo permanece
   em entrada/ para que a próxima tentativa reenvie o lote completo sem perda de dados.



- **PythonSensor:** Inspeciona os offsets iniciais (beginning_offsets) e finais
 (end_offsets) de todas as partições do tópico g14_parquet via KafkaConsumer, 
 aguardando até que a soma de mensagens no tópico seja maior ou igual ao total
  retornado via XCom pela task anterior. Por quê? Garante confirmação ponta a
   ponta (observabilidade): a DAG só é dada como concluída com sucesso quando 
   o broker Kafka confirma que as mensagens estão persistidas e visíveis para consumo no Kafbat.



## Evidências

https://drive.google.com/file/d/1Hoj2WvpSagBdVz5zrf2Q6G3mJCeHo2iT/view?usp=drivesdk
video aberto a qualquer um com o link

## Problemas que enfrentamos

Variáveis do .env não reconhecidas dentro do contêiner (GRUPO_ID e CHAVE_GRUPO): 
Inicialmente editamos o arquivo .env com os contêineres já em execução, e o 
script gerar_parquet.py reclamou que as variáveis não estavam definidas. 
Resolvemos garantindo que o .env estivesse na raiz de bigdata_airflow e 
rodando docker compose up -d --force-recreate para injetar as variáveis 
no ambiente do airflow-scheduler.

Dígito faltante na chave ao rodar manualmente via CLI: No primeiro teste 
via linha de comando passamos --chave a14-7f6c1 (sem o 5 final de a14-7f6c15), 
o que gerou um arquivo Parquet com assinatura inválida. Corrigimos o .env com 
a chave completa e geramos novamente o lote para sobrescrever o arquivo com a 
assinatura correta do Grupo 14.

Serialização JSON de tipos nativos do Parquet (Decimal e datetime): O json.dumps
 padrão falha ao serializar colunas numéricas decimais e timestamps vindos do PyArrow.
  Resolvemos implementando um serializador customizado que converte Decimal para str
   e datetime para string ISO-8601.


## Divisão do trabalho

Bruno Benetti: Configuração do ambiente Docker (Kafka, Alarik e Airflow), 
configuração de credenciais (.env), implementação da DAG dag_grupo.py 
(S3KeySensor, leitura em lotes com PyArrow, produtor Kafka e PythonSensor), 
geração da amostra amostra_kafka.json e gravação das evidências.
