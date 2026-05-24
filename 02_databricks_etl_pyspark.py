# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline de Engenharia de Dados: Telecom Analytics (Medallion Architecture)
# MAGIC 
# MAGIC **Objetivo:** Processar, limpar e modelar dados transacionais de Telecomunicações para análise de operações de campo, churn de clientes e consumo de estoque.
# MAGIC 
# MAGIC **Tecnologias:** PySpark, Spark SQL, Delta Lake, Databricks.
# MAGIC 
# MAGIC **Arquitetura:**
# MAGIC - **Bronze:** Dados Brutos (Ingestão/Simulação)
# MAGIC - **Silver:** Dados Limpos, Padronizados e Tipados
# MAGIC - **Gold:** Modelo Dimensional (Star Schema) pronto para consumo no Power BI

# COMMAND ----------

# Importando bibliotecas necessárias
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, coalesce, lit, to_date, to_timestamp, datediff, round, expr, sum as _sum, avg, count
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
import datetime

# Inicializando a sessão Spark (nativo no Databricks)
spark = SparkSession.builder.appName("TelecomETLPipeline").getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Ingestão e Simulação de Dados (Camada Bronze)
# MAGIC Para tornar este portfólio executável por qualquer pessoa, simulamos dados transacionais realistas da operação de Telecom.

# COMMAND ----------

# DBTITLE 1,Definindo schemas e gerando dados simulados (Bronze)
# Schema de Clientes
schema_clientes = StructType([
    StructField("id_cliente", StringType(), False),
    StructField("nome_cliente", StringType(), True),
    StructField("tipo_plano", StringType(), True),
    StructField("velocidade_mb", IntegerType(), True),
    StructField("valor_mensalidade", DoubleType(), True),
    StructField("regiao_uf", StringType(), True),
    StructField("cidade", StringType(), True),
    StructField("status_contrato", StringType(), True),
    StructField("data_adesao", StringType(), True),
    StructField("data_cancelamento", StringType(), True),
    StructField("data_nascimento", StringType(), True),
    StructField("nps_historico", IntegerType(), True),
    StructField("data_ultima_atualizacao", StringType(), True)
])

# Dados fictícios de clientes (incluindo alguns registros duplicados e nulos para demonstrar limpeza)
dados_clientes = [
    ("CLI001", "Ana Silva", "Fibra 500MB", 500, 149.90, "SP", "São Paulo", "Ativo", "2024-01-15", None, "1990-05-20", 9, "2026-05-24 10:00:00"),
    ("CLI002", "Bruno Souza", "Coaxial 200MB", 200, 99.90, "RJ", "Rio de Janeiro", "Cancelado", "2024-03-10", "2025-11-15", "1985-08-12", 4, "2025-11-15 15:30:00"),
    ("CLI003", "Carlos Oliveira", "Fibra 500MB", 500, 149.90, "MG", "Belo Horizonte", "Ativo", "2024-06-01", None, "1978-11-30", 8, "2026-05-24 10:00:00"),
    ("CLI004", "Daniela Lima", "ADSL 50MB", 50, 69.90, "PR", "Curitiba", "Ativo", "2025-01-20", None, "1995-02-14", 10, "2026-05-24 10:00:00"),
    ("CLI005", "Eduardo Costa", "Fibra 1GB", 1000, 199.90, "SP", "Campinas", "Cancelado", "2023-05-10", "2024-08-12", "1982-04-25", 2, "2024-08-12 18:00:00"),
    # Registro Duplicado para demonstrar desduplicação
    ("CLI001", "Ana Silva", "Fibra 500MB", 500, 149.90, "SP", "São Paulo", "Ativo", "2024-01-15", None, "1990-05-20", 9, "2026-05-24 11:00:00"), 
    # Registro com campo nulo
    ("CLI006", "Fernanda Rocha", "Fibra 200MB", 200, 109.90, "SC", "Florianópolis", "Ativo", "2025-05-01", None, None, None, "2026-05-24 10:00:00")
]

df_clientes_bronze = spark.createDataFrame(dados_clientes, schema=schema_clientes)

# Schema de Visitas Técnicas
schema_visitas = StructType([
    StructField("id_visita", StringType(), False),
    StructField("id_cliente", StringType(), True),
    StructField("id_tecnico", StringType(), True),
    StructField("tipo_servico", StringType(), True),
    StructField("status_visita", StringType(), True),
    StructField("data_agendamento", StringType(), True),
    StructField("data_inicio_atendimento", StringType(), True),
    StructField("data_fim_atendimento", StringType(), True),
    StructField("tempo_deslocamento_minutos", IntegerType(), True),
    StructField("sla_limite_horas", IntegerType(), True),
    StructField("motivo_cancelamento", StringType(), True),
    StructField("data_ultima_atualizacao", StringType(), True)
])

dados_visitas = [
    ("VIS001", "CLI001", "TEC01", "Instalação", "Concluída", "2024-01-16 08:00:00", "2024-01-16 08:45:00", "2024-01-16 10:15:00", 30, 4, None, "2024-01-16 10:30:00"),
    ("VIS002", "CLI002", "TEC02", "Reparo (Sem Sinal)", "Concluída", "2025-02-10 14:00:00", "2025-02-10 15:20:00", "2025-02-10 19:30:00", 45, 4, None, "2025-02-10 20:00:00"), # Fora do SLA (5h30m total)
    ("VIS003", "CLI003", "TEC01", "Reparo (Lentidão)", "Concluída", "2025-05-12 09:00:00", "2025-05-12 09:30:00", "2025-05-12 11:00:00", 15, 24, None, "2025-05-12 11:30:00"),
    ("VIS004", "CLI004", "TEC03", "Instalação", "Concluída", "2025-01-22 10:00:00", "2025-01-22 10:15:00", "2025-01-22 12:00:00", 10, 8, None, "2025-01-22 12:15:00"),
    ("VIS005", "CLI005", "TEC02", "Reparo (Sem Sinal)", "Cancelada", "2024-05-20 13:00:00", None, None, None, 4, "Cliente ausente", "2024-05-20 14:00:00")
]

df_visitas_bronze = spark.createDataFrame(dados_visitas, schema=schema_visitas)

# Schema de Cadastro de Materiais (Estoque)
schema_estoque = StructType([
    StructField("id_material", StringType(), False),
    StructField("nome_material", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("quantidade_disponivel", IntegerType(), True),
    StructField("estoque_minimo_seguranca", IntegerType(), True),
    StructField("custo_unitario", DoubleType(), True),
    StructField("data_ultimo_inventario", StringType(), True)
])

dados_estoque = [
    ("MAT001", "Modem ONT Wi-Fi 6", "Equipamentos", 15, 20, 180.00, "2026-05-20 08:00:00"), # Abaixo do estoque mínimo
    ("MAT002", "Cabo Drop Fibra (Metros)", "Cabos", 1500, 500, 0.45, "2026-05-20 08:00:00"),
    ("MAT003", "Conector Optico APC", "Conectores", 120, 200, 1.20, "2026-05-20 08:00:00"),   # Abaixo do estoque mínimo
    ("MAT004", "Splitter Optico 1x8", "Equipamentos", 45, 15, 35.50, "2026-05-20 08:00:00")
]

df_estoque_bronze = spark.createDataFrame(dados_estoque, schema=schema_estoque)

# Schema de Consumo de Materiais
schema_consumo = StructType([
    StructField("id_consumo", StringType(), False),
    StructField("id_visita", StringType(), True),
    StructField("id_material", StringType(), True),
    StructField("quantidade_consumida", IntegerType(), True),
    StructField("data_consumo", StringType(), True)
])

dados_consumo = [
    ("CON001", "VIS001", "MAT001", 1, "2024-01-16 09:30:00"),
    ("CON002", "VIS001", "MAT002", 80, "2024-01-16 09:30:00"),
    ("CON003", "VIS001", "MAT003", 2, "2024-01-16 09:30:00"),
    ("CON004", "VIS002", "MAT002", 120, "2025-02-10 17:00:00"),
    ("CON005", "VIS003", "MAT002", 30, "2025-05-12 10:15:00")
]

df_consumo_bronze = spark.createDataFrame(dados_consumo, schema=schema_consumo)

print("Etapa 1: Ingestão de Dados Bronze concluída com sucesso.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Limpeza e Padronização de Dados (Camada Silver)
# MAGIC Tratamento de nulos, desduplicação (retendo o registro mais atualizado), e conversão correta de tipos de dados.

# COMMAND ----------

# DBTITLE 1,ETL Silver: Clientes
# Desduplicação de clientes baseada no id_cliente e ordenado por data_ultima_atualizacao desc
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec_cliente = Window.partitionBy("id_cliente").orderBy(col("data_ultima_atualizacao").desc())

df_clientes_silver = df_clientes_bronze \
    .withColumn("row_num", row_number().over(window_spec_cliente)) \
    .filter(col("row_num") == 1) \
    .drop("row_num") \
    .withColumn("data_adesao", to_date(col("data_adesao"), "yyyy-MM-dd")) \
    .withColumn("data_cancelamento", to_date(col("data_cancelamento"), "yyyy-MM-dd")) \
    .withColumn("data_nascimento", to_date(col("data_nascimento"), "yyyy-MM-dd")) \
    .withColumn("data_ultima_atualizacao", to_timestamp(col("data_ultima_atualizacao"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("nps_historico", coalesce(col("nps_historico"), lit(-1))) # -1 representará NPS não avaliado

# DBTITLE 1,ETL Silver: Visitas Técnicas
df_visitas_silver = df_visitas_bronze \
    .withColumn("data_agendamento", to_timestamp(col("data_agendamento"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("data_inicio_atendimento", to_timestamp(col("data_inicio_atendimento"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("data_fim_atendimento", to_timestamp(col("data_fim_atendimento"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("data_ultima_atualizacao", to_timestamp(col("data_ultima_atualizacao"), "yyyy-MM-dd HH:mm:ss")) \
    .fillna({"tempo_deslocamento_minutos": 0, "motivo_cancelamento": "Sem Observações"})

# DBTITLE 1,ETL Silver: Estoque e Consumo
df_estoque_silver = df_estoque_bronze \
    .withColumn("data_ultimo_inventario", to_timestamp(col("data_ultimo_inventario"), "yyyy-MM-dd HH:mm:ss"))

df_consumo_silver = df_consumo_bronze \
    .withColumn("data_consumo", to_timestamp(col("data_consumo"), "yyyy-MM-dd HH:mm:ss"))

print("Etapa 2: Transformação da camada Silver finalizada.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Modelagem Dimensional e Lógica de Negócios (Camada Gold)
# MAGIC Criação de tabelas de Fato e Dimensão prontas para o Power BI, incluindo cálculo de KPIs complexos em tempo de execução como SLA e Churn.

# COMMAND ----------

# DBTITLE 1,Gold: dim_clientes (Enriquecimento de informações de Churn)
df_gold_dim_clientes = df_clientes_silver \
    .withColumn("idade_anos", round(datediff(lit(datetime.date.today()), col("data_nascimento")) / 365.25, 1)) \
    .withColumn("tempo_permanencia_meses", 
                round(when(col("status_contrato") == "Cancelado", 
                           datediff(col("data_cancelamento"), col("data_adesao")) / 30.43)
                      .otherwise(datediff(lit(datetime.date.today()), col("data_adesao")) / 30.43), 1)) \
    .withColumn("is_churn", when(col("status_contrato") == "Cancelado", 1).otherwise(0)) \
    .select(
        col("id_cliente").alias("sk_cliente"), # Surrogate Key representativa
        "nome_cliente", "tipo_plano", "velocidade_mb", "valor_mensalidade", 
        "regiao_uf", "cidade", "status_contrato", "data_adesao", 
        "data_cancelamento", "idade_anos", "tempo_permanencia_meses", "is_churn", "nps_historico"
    )

# DBTITLE 1,Gold: dim_materiais (Cálculo de Custo de Inventário e Status de Segurança)
df_gold_dim_materiais = df_estoque_silver \
    .withColumn("valor_total_inventario", round(col("quantidade_disponivel") * col("custo_unitario"), 2)) \
    .withColumn("status_estoque", 
                when(col("quantidade_disponivel") == 0, "Sem Estoque")
                .when(col("quantidade_disponivel") < col("estoque_minimo_seguranca"), "Necessita Reabastecimento Urgente")
                .when(col("quantidade_disponivel") <= (col("estoque_minimo_seguranca") * 1.3), "Alerta de Estoque Baixo")
                .otherwise("Nível Saudável")) \
    .select(
        col("id_material").alias("sk_material"),
        "nome_material", "categoria", "quantidade_disponivel", 
        "estoque_minimo_seguranca", "custo_unitario", "valor_total_inventario", "status_estoque"
    )

# DBTITLE 1,Gold: fat_visitas_tecnicas (Cálculo de SLA, MTTR e Resolução)
# Calcula duração em minutos e horas para análise de SLA
df_gold_fat_visitas = df_visitas_silver \
    .withColumn("tempo_resolucao_horas", 
                round((col("data_fim_atendimento").cast("long") - col("data_agendamento").cast("long")) / 3600, 2)) \
    .withColumn("tempo_atendimento_minutos", 
                round((col("data_fim_atendimento").cast("long") - col("data_inicio_atendimento").cast("long")) / 60, 2)) \
    .withColumn("is_sla_compliance", 
                when((col("status_visita") == "Concluída") & (col("tempo_resolucao_horas") <= col("sla_limite_horas")), 1)
                .when(col("status_visita") == "Cancelada", None)
                .otherwise(0)) \
    .select(
        col("id_visita").alias("sk_visita"),
        col("id_cliente").alias("fk_cliente"),
        "id_tecnico", "tipo_servico", "status_visita", 
        "data_agendamento", "data_inicio_atendimento", "data_fim_atendimento",
        "tempo_deslocamento_minutos", "tempo_atendimento_minutos", "tempo_resolucao_horas",
        "sla_limite_horas", "is_sla_compliance", "motivo_cancelamento"
    )

# DBTITLE 1,Gold: fat_consumo_materiais (Consumo de estoque valorizado por visita)
df_gold_fat_consumo = df_consumo_silver.join(df_estoque_silver, "id_material", "inner") \
    .withColumn("custo_total_consumo", round(col("quantidade_consumida") * col("custo_unitario"), 2)) \
    .select(
        col("id_consumo").alias("sk_consumo"),
        col("id_visita").alias("fk_visita"),
        col("id_material").alias("fk_material"),
        "quantidade_consumida", "data_consumo", "custo_total_consumo"
    )

print("Etapa 3: Modelagem da camada Gold (Tabelas Fato e Dimensão) concluída.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Persistência dos Dados no Delta Lake
# MAGIC Salvando os dados no formato Delta de forma otimizada para consulta no Power BI.

# COMMAND ----------

# DBTITLE 1,Gravando as tabelas Gold em Delta Lake (Overwrite local para simulação)
# Em ambiente Databricks de produção, estas tabelas seriam persistidas no Unity Catalog ou DBFS.
# Exemplo: df_gold_dim_clientes.write.format("delta").mode("overwrite").saveAsTable("gold.dim_clientes")

# Para demonstração no portfólio, gravamos na pasta temporária /tmp/telecom_gold/
path_gold = "dbfs:/tmp/telecom_gold/"

df_gold_dim_clientes.write.format("delta").mode("overwrite").save(f"{path_gold}dim_clientes")
df_gold_dim_materiais.write.format("delta").mode("overwrite").save(f"{path_gold}dim_materiais")
df_gold_fat_visitas.write.format("delta").mode("overwrite").save(f"{path_gold}fat_visitas")
df_gold_fat_consumo.write.format("delta").mode("overwrite").save(f"{path_gold}fat_consumo")

print("Etapa 4: Dados gravados com sucesso no formato Delta Lake!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validação Analítica Rápidas (Sanity Check)
# MAGIC Verificação estatística das tabelas criadas para assegurar a consistência dos dados gerados.

# COMMAND ----------

# DBTITLE 1,Visualizando o Resumo de SLA e Churn Gerados
print("--- RESUMO DE SLA DE VISITAS ---")
df_gold_fat_visitas.groupBy("status_visita", "is_sla_compliance").count().show()

print("--- RESUMO DE CHURN DE CLIENTES ---")
df_gold_dim_clientes.groupBy("status_contrato", "is_churn").agg(
    count("sk_cliente").alias("total_clientes"),
    round(avg("tempo_permanencia_meses"), 1).alias("tempo_medio_meses_permanencia")
).show()
