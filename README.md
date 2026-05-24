# Telecom Analytics Pipeline: Churn, SLA de Operações e Gestão de Estoque

[![SQL](https://img.shields.io/badge/SQL-Extraction%20%26%20DDL-blue.svg)](01_db_extraction_queries.sql)
[![PySpark](https://img.shields.io/badge/PySpark-Databricks%20ETL-orange.svg)](02_databricks_etl_pyspark.py)
[![Power Query M](https://img.shields.io/badge/Power%20Query%20M-Data%20Ingestion-teal.svg)](03_power_query_etl.m)
[![DAX](https://img.shields.io/badge/DAX-Semantic%20Model-yellow.svg)](04_dax_semantic_model.dax)

Este repositório contém um projeto de portfólio completo de ponta a ponta (End-to-End) focado na indústria de **Telecomunicações**. Ele simula e implementa uma infraestrutura moderna de dados (Modern Data Stack) combinando extração de banco transacional, pipeline de ETL em nuvem (Databricks + PySpark) na arquitetura Medallion (Bronze/Silver/Gold) e modelagem semântica robusta em Power BI (M + DAX).

---

## 1. Contexto de Negócio e Desafios

O projeto aborda três das maiores dores operacionais de uma operadora de Telecom:

1. **Churn de Clientes (Cancelamento):** Rastreabilidade de clientes cancelados, identificação de cohorts de adesão e cruzamento com notas de NPS (Net Promoter Score) e plano contratado para identificar padrões preditivos de evasão.
2. **SLA de Visitas Técnicas:** Monitoramento de ordens de serviço (Instalação e Reparo), tempo médio de atendimento (MTTR - Mean Time to Repair), tempo de deslocamento dos técnicos e índice de cumprimento do acordo de nível de serviço (SLA).
3. **Consumo e Estoque de Materiais:** Relação direta entre as visitas técnicas concluídas e a baixa de materiais consumidos em campo (cabos, modens, conectores), identificando pontos de ressuprimento crítico (Safety Stock) e custo operacional de materiais.

---

## 2. Arquitetura de Dados

O pipeline de processamento foi desenhado seguindo a **Arquitetura Medallion** utilizando **Delta Lake**:

```mermaid
graph TD
    subgraph 1. Camada de Origem
        DB[(Transacional SQL)] -->|Extração SQL| SQL_Ext[01_db_extraction_queries.sql]
    end

    subgraph 2. Lakehouse - Databricks Delta Lake
        SQL_Ext -->|Ingestão Bronze| Bronze[(Bronze Layer: Raw Parquet/JSON)]
        Bronze -->|Limpeza e Tipagem| Silver[(Silver Layer: Cleaned Data)]
        Silver -->|Modelagem Estrela e KPIs| Gold[(Gold Layer: Star Schema tables)]
        
        Notebook[02_databricks_etl_pyspark.py] -.->|Orquestra ETL| Bronze
        Notebook -.->|Orquestra ETL| Silver
        Notebook -.->|Orquestra ETL| Gold
    end

    subgraph 3. Camada Semântica & Visual
        Gold -->|Power Query M Connectors| PQ_M[03_power_query_etl.m]
        PQ_M -->|Modelo de Dados| PBI[Power BI Semantic Model]
        DAX[04_dax_semantic_model.dax] -.->|Cria Medidas e Inteligência| PBI
        PBI -->|Visualização| Dashboard[Dashboard Executivo & Operacional]
    end

    style Notebook fill:#ff8533,stroke:#333,stroke-width:2px,color:#fff
    style PQ_M fill:#008080,stroke:#333,stroke-width:2px,color:#fff
    style DAX fill:#ffd700,stroke:#333,stroke-width:2px,color:#000
    style SQL_Ext fill:#1e90ff,stroke:#333,stroke-width:2px,color:#fff
```

---

## 3. Dicionário de Arquivos do Repositório

* **[01_db_extraction_queries.sql](file:///c:/Users/Pauli/Downloads/portfolio/01_db_extraction_queries.sql)**
  * **Função:** Script de DDL (Data Definition Language) do banco transacional simulado e consultas SQL analíticas complexas com uso de CTEs, agregações e filtros incrementais para alimentação do Data Lake.
* **[02_databricks_etl_pyspark.py](file:///c:/Users/Pauli/Downloads/portfolio/02_databricks_etl_pyspark.py)**
  * **Função:** Notebook Python/PySpark autossuficiente para execução no Databricks. Ele gera a massa de dados sintética de simulação, limpa dados corrompidos ou nulos, calcula métricas de negócios (como SLA em segundos, flag de churn e tempo de permanência) e exporta em tabelas Delta.
* **[03_power_query_etl.m](file:///c:/Users/Pauli/Downloads/portfolio/03_power_query_etl.m)**
  * **Função:** Códigos em linguagem M para conexão direta e parametrizada entre o Power BI Desktop e o cluster Databricks SQL Endpoints.
* **[04_dax_semantic_model.dax](file:///c:/Users/Pauli/Downloads/portfolio/04_dax_semantic_model.dax)**
  * **Função:** Definição física dos relacionamentos do Modelo Estrela (Star Schema), script de criação da tabela de dimensão calendário (`dCalendario`) e todas as medidas analíticas estruturadas (Inteligência de Tempo, Churn Móvel, Taxa de SLA e inventário).
* **[docker-compose.yml](file:///c:/Users/Pauli/Downloads/portfolio/docker-compose.yml)**
  * **Função:** Arquivo de orquestração Docker para rodar um banco de dados PostgreSQL localmente de forma limpa.
* **[05_populate_postgresql_data.sql](file:///c:/Users/Pauli/Downloads/portfolio/05_populate_postgresql_data.sql)**
  * **Função:** Script SQL para popular o banco de dados PostgreSQL local com dados fictícios para validação das queries de extração.

---

## 4. Especificações de UX/UI do Dashboard (Wireframe Conceitual)

O painel é estruturado em **3 telas (Visões)** focadas em personas distintas:

### Tela 1: Churn & NPS (Foco: Diretoria de Customer Experience)
* **Visual Cards:** Receita Recorrente Mensal (MRR), Churn Rate (%), Clientes Ativos, NPS Médio.
* **Gráfico 1 (Linhas):** Evolução da Taxa Churn Movel 12M vs. NPS Médio.
* **Gráfico 2 (Barras Horizontais):** Churn Rate por Região (UF) e Cidade.
* **Gráfico 3 (Matriz Cohort):** Retenção de Clientes por mês de adesão ao longo do tempo (Cohort Analysis).

### Tela 2: SLA e Eficiência de Campo (Foco: Gerência de Operações)
* **Visual Cards:** Total Visitas, SLA Compliance Rate (Alvo: 85%), MTTR (Tempo Médio de Atendimento em minutos), Tempo Médio de Deslocamento.
* **Gráfico 1 (Velocímetro/Gauge):** SLA Compliance Rate vs Meta.
* **Gráfico 2 (Colunas Empilhadas):** Volume de Visitas por Tipo de Serviço (Instalação vs Reparo) e Status (Concluída, Cancelada).
* **Gráfico 3 (Dispersão):** Tempo Médio de Deslocamento vs Tempo de Atendimento por Técnico (Identificação de outliers operacionais).

### Tela 3: Custos e Estoque (Foco: Gerência de Logística)
* **Visual Cards:** Custo Total Consumido, Valor Total do Estoque Físico, Quantidade de Materiais Sem Estoque (Alerta).
* **Gráfico 1 (Tabela de Alerta Crítico):** Nome do Material | Estoque Atual | Estoque Mínimo | Status (Urgente / Saudável).
* **Gráfico 2 (Rosca/Donut):** Custo de Consumo por Categoria de Material (Cabos, Equipamentos, Conectores).
* **Gráfico 3 (Barras Clustered):** Principais Técnicos que mais consomem materiais por região geográfica.

---

## 5. Como Reproduzir e Utilizar

1. **Camada de Dados Transacional (PostgreSQL via Docker):**
   * Certifique-se de que o Docker Desktop está aberto e rodando.
   * No terminal do projeto, suba o contêiner: `docker compose up -d`
   * Importe o esquema de tabelas: `Get-Content 01_db_extraction_queries.sql | docker exec -i pg-telecom psql -U postgres -d telecom_db -v data_corte="'2000-01-01'"`
   * Popule o banco com dados de teste: `Get-Content 05_populate_postgresql_data.sql | docker exec -i pg-telecom psql -U postgres -d telecom_db`

2. **Executar o Pipeline no Databricks:**
   * Crie um novo notebook no seu Databricks e importe o arquivo [02_databricks_etl_pyspark.py](file:///c:/Users/Pauli/Downloads/portfolio/02_databricks_etl_pyspark.py). Você pode executá-lo imediatamente; ele irá criar a base simulada localmente e salvar os resultados da camada Gold na pasta de cache `/tmp/telecom_gold/` no formato Delta.

3. **Configurar Conexão no Power BI:**
   * Crie os parâmetros `pServerHost` e `pHTTPPath` no Power Query do seu Power BI Desktop.
   * Abra o "Editor Avançado" das suas tabelas de destino e substitua o código pelo conteúdo correspondente disponível no arquivo [03_power_query_etl.m](file:///c:/Users/Pauli/Downloads/portfolio/03_power_query_etl.m).

4. **Modelagem de Dados e Medidas:**
   * Crie a tabela calculada `dCalendario` utilizando o código do arquivo [04_dax_semantic_model.dax](file:///c:/Users/Pauli/Downloads/portfolio/04_dax_semantic_model.dax).
   * Estabeleça as relações físicas mostradas na Seção 1 do script DAX.
   * Crie uma tabela vazia chamada `_Medidas` e importe todas as fórmulas DAX listadas na Seção 2 para esta tabela para manter seu projeto limpo e organizado.
