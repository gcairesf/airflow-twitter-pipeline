# Twitter Data Pipeline com Apache Airflow

Pipeline de extração de dados desenvolvido com **Apache Airflow**, que coleta tweets de uma API do Twitter gratuita e fictícia (simulando a Twitter API v2, já que a API oficial se tornou paga) e os armazena em um data lake local particionado por data.

Projeto desenvolvido durante o curso [Apache Airflow: extração de dados](https://cursos.alura.com.br/course/apache-airflow-extracao-dados) (Alura), como forma de praticar a construção de componentes customizados do Airflow (Hooks, Operators e DAGs) para orquestrar a extração de dados de uma API REST.

## Como funciona

O pipeline é composto por três componentes customizados do Airflow, organizados em camadas:

**`TwitterHook`** (`hook/twitter_hook.py`) — estende `HttpHook` e é responsável pela comunicação com a API:
- Monta a URL de busca (`/2/tweets/search/recent`) com os parâmetros de query, campos de tweet (`tweet.fields`) e de usuário (`user.fields`), além do intervalo de tempo (`start_time`/`end_time`).
- Faz a paginação automática das respostas usando o `next_token` retornado pela API, limitando a até 10 páginas por execução.
- Usa a conexão HTTP configurada no Airflow (`twitter_default`) para resolver a URL base da API.

**`TwitterOperator`** (`operators/twitter_operator.py`) — estende `BaseOperator` e orquestra a extração:
- Cria a pasta de destino do arquivo, caso não exista.
- Chama o `TwitterHook` e grava cada página de resultado como uma linha JSON no arquivo de saída, no formato **NDJSON (JSON Lines)**.
- Expõe `query`, `file_path`, `start_time` e `end_time` como `template_fields`, permitindo o uso de templates Jinja do Airflow.

**`TwitterDAG`** (`dags/twitter_dag.py`) — define a orquestração:
- DAG `TwitterDAG`, com execução diária (`schedule_interval="@daily"`).
- Task `twitter_datascience`, que busca tweets contendo o termo `datascience`.
- Usa templates do Airflow (`{{ ds }}`, `{{ ds_nodash }}`, `data_interval_start`, `data_interval_end`) para definir dinamicamente o intervalo de busca e o caminho de saída.
- Os dados são salvos particionados por data de extração, seguindo o padrão `datalake/twitter_datascience/extract_date=<data>/datascience_<data>.json`.

## Estrutura do projeto

```
airflow-pipeline/
├── dags/
│   └── twitter_dag.py        # Definição da DAG e agendamento
├── operators/
│   └── twitter_operator.py   # Operator customizado: orquestra a extração e grava os dados
└── hook/
    └── twitter_hook.py       # Hook customizado: monta requisições e pagina a API
```

## Tecnologias e conceitos aplicados

- **Apache Airflow**: DAGs, Hooks e Operators customizados, Connections, templates Jinja (`ds`, `ds_nodash`, `data_interval_start`, `data_interval_end`).
- **Python**: `requests`, `json`, `pathlib`, `datetime`.
- **Integração com API REST**: autenticação via Airflow Connection, paginação por token, filtragem por intervalo de tempo.
- **Modelagem de data lake**: particionamento dos dados por data de extração (padrão semelhante ao Hive partitioning) e armazenamento em formato NDJSON.

## Pré-requisitos para execução

- Ambiente com Apache Airflow instalado (o projeto foi desenvolvido com a estrutura de pastas `dags/`, `operators/` e `hook/` reconhecida pelo Airflow).
- Uma **Connection** HTTP chamada `twitter_default` configurada no Airflow, apontando para a URL base da API gratuita/fictícia utilizada no curso.
- Com o ambiente do Airflow ativo, a DAG `TwitterDAG` aparecerá na interface web e poderá ser executada manualmente ou pelo agendamento diário configurado.

## Sobre o projeto

Este é um projeto de estudo, focado em fixar os conceitos de extração e orquestração de dados com Airflow — não uma aplicação de produção. Ele faz parte do meu portfólio e demonstra a aplicação prática de Hooks e Operators customizados, um padrão comum em pipelines de dados reais que consomem APIs externas.
