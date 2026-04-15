# Databricks notebook source
# MAGIC %md
# MAGIC # Exercício 2: ELT com Spark SQL e Python
# MAGIC
# MAGIC ## Objetivos de aprendizagem
# MAGIC No final deste exercício, será capaz de:
# MAGIC - Ingerir dados de múltiplas fontes (JSON, CSV, Parquet)
# MAGIC - Realizar joins entre tabelas com diferentes estratégias
# MAGIC - Usar window functions para análises avançadas (ROW_NUMBER, RANK, médias móveis)
# MAGIC - Aplicar agregações e pivots para reformatar dados
# MAGIC - Criar e registar UDFs em Python para uso em queries SQL
# MAGIC - Otimizar tabelas com Z-ordering
# MAGIC - Compreender a diferença entre cache() e persist()
# MAGIC
# MAGIC ## Duração: ~50 minutos
# MAGIC
# MAGIC ## Pré-requisitos
# MAGIC - Ter executado o notebook **setup/setup.py**

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuração do ambiente

# COMMAND ----------

import re

current_user = spark.sql("SELECT current_user()").collect()[0][0]
username = current_user.split("@")[0]
clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())

catalog_name = f"ipiranga_workshop_{clean_username}"

spark.sql(f"USE CATALOG {catalog_name}")
spark.sql(f"USE SCHEMA default")

working_dir = f"/Volumes/{catalog_name}/default/raw"

print(f"Catálogo ativo: {catalog_name}")
print(f"Diretório de trabalho: {working_dir}")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte A — Padrões de Ingestão de Dados
# MAGIC
# MAGIC O Spark suporta leitura de múltiplos formatos de ficheiros. Vamos explorar os três formatos mais comuns em pipelines de dados.

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.1 — Ler dados JSON

# COMMAND ----------

# Ler ficheiros JSON do volume
orders_json_path = f"{working_dir}/orders/00.json"

# TODO: Leia os ficheiros JSON do volume usando spark.read.json()
# Caminho: orders_json_path (definido acima)
# Depois: imprima a contagem, printSchema() e display()
# Guarde o resultado numa variável chamada df_orders (necessária para secções seguintes)
df_orders = None  # Substitua None pelo seu código: spark.read.json(...)

# COMMAND ----------

# MAGIC %md
# MAGIC **Nota:** O `spark.read.json()` infere o schema automaticamente. Para ficheiros grandes em produção, é recomendável definir o schema explicitamente para evitar a passagem extra de leitura.

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.2 — Ler dados CSV

# COMMAND ----------

# Criar um ficheiro CSV de exemplo no volume
csv_data = """product_id,product_name,category,price
PROD-001,Laptop,Electronics,1200.00
PROD-002,Phone,Electronics,800.00
PROD-003,Tablet,Electronics,450.00
PROD-004,Headphones,Electronics,150.00
PROD-005,Monitor,Electronics,600.00
PROD-006,Keyboard,Peripherals,120.00
PROD-007,Mouse,Peripherals,45.00
PROD-008,Webcam,Peripherals,89.00
"""

dbutils.fs.put(f"{working_dir}/products.csv", csv_data, overwrite=True)

# TODO: Leia o ficheiro CSV usando spark.read com opções header e inferSchema
# Caminho: f"{working_dir}/products.csv"
# Opções: .option("header", "true").option("inferSchema", "true")
# Guarde numa variável chamada df_products e registe como temp view:
# df_products.createOrReplaceTempView("products_csv")
df_products = None  # Substitua None pelo seu código: spark.read.option(...).csv(...)

# COMMAND ----------

# MAGIC %md
# MAGIC **Opções importantes do CSV:**
# MAGIC - `header`: indica que a primeira linha contém os nomes das colunas
# MAGIC - `inferSchema`: deteta automaticamente os tipos de dados (sem isto, tudo é StringType)
# MAGIC - `delimiter`: para ficheiros com separadores diferentes de vírgula (ex: `\t` para TSV)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A.3 — Ler e escrever Parquet

# COMMAND ----------

# Escrever os pedidos como Parquet
parquet_path = f"{working_dir}/orders_parquet"

# TODO: Escreva df_orders como Parquet e leia de volta
# Nota: Requer ter completado A.1 (df_orders deve estar definido)
# 1. df_orders.write.mode("overwrite").parquet(parquet_path)
# 2. df_parquet = spark.read.parquet(parquet_path)
# 3. print(f"Registos: {df_parquet.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Porque preferir Parquet?**
# MAGIC - Formato **colunar** — leitura eficiente de colunas específicas
# MAGIC - **Schema embebido** — não precisa de inferência
# MAGIC - **Compressão** — ficheiros significativamente menores que JSON/CSV
# MAGIC - **Predicate pushdown** — filtragem ao nível do ficheiro
# MAGIC
# MAGIC **Delta Lake** é construído sobre Parquet, adicionando o transaction log para ACID, Time Travel e muito mais.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte B — Joins
# MAGIC
# MAGIC Os joins permitem combinar dados de múltiplas tabelas. Vamos explorar os tipos mais comuns.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.1 — INNER JOIN
# MAGIC
# MAGIC Retorna apenas os registos que existem em **ambas** as tabelas.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Criar views temporárias para facilitar os joins
# MAGIC -- (os dados de clientes têm apenas INSERTs, UPDATEs e DELETEs misturados)
# MAGIC CREATE OR REPLACE TEMP VIEW customers_active AS
# MAGIC SELECT customer_id, name, email, city, state
# MAGIC FROM customers_raw
# MAGIC WHERE operation = 'INSERT';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Faça um INNER JOIN entre orders_volume e customers_active por customer_id
# MAGIC -- Nota: Usamos orders_volume (174 pedidos) que tem customer_id compatível com customers_active
# MAGIC -- Colunas: order_id, order_timestamp, customer_name (c.name), city, state

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.2 — LEFT JOIN e ANTI JOIN

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: LEFT JOIN de todos os pedidos (orders_volume) com clientes
# MAGIC -- Mostre 'Sem dados' quando o cliente não existir

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: ANTI JOIN para encontrar pedidos (orders_volume) de clientes que NÃO existem na tabela
# MAGIC -- Colunas: o.order_id, o.customer_id
# MAGIC -- Dica: LEFT ANTI JOIN

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.3 — Broadcast Join
# MAGIC
# MAGIC Quando uma das tabelas é pequena, o Spark pode enviá-la para todos os executores em vez de fazer shuffle. Isto melhora drasticamente o desempenho.

# COMMAND ----------

# Broadcast join — requer ter completado A.2 (products_csv temp view)
# Nota: Se ainda não completou A.2, este bloco irá falhar. Complete A.2 primeiro.
try:
    df_broadcast = spark.sql("""
        SELECT /*+ BROADCAST(p) */
          o.order_id,
          o.product,
          p.category,
          p.price
        FROM orders_lab o
        INNER JOIN products_csv p ON lower(o.product) = lower(p.product_name)
        ORDER BY o.order_id
    """)
    df_broadcast.display()
except Exception as e:
    print(f"Complete a secção A.2 primeiro para criar a temp view products_csv.\nErro: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Quando usar Broadcast:**
# MAGIC - Uma das tabelas é pequena (< 10 MB por predefinição)
# MAGIC - O Spark pode fazer broadcast automaticamente, mas o hint `/*+ BROADCAST(t) */` força o comportamento
# MAGIC - Evita operações de shuffle dispendiosas na rede

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte C — Window Functions
# MAGIC
# MAGIC As **window functions** permitem cálculos sobre conjuntos de linhas relacionadas sem agrupar os dados. São essenciais para rankings, totais acumulados e médias móveis.

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.1 — ROW_NUMBER: Ordenar pedidos por cliente

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Use ROW_NUMBER() para numerar os pedidos de cada cliente
# MAGIC -- Tabela: orders_volume
# MAGIC -- PARTITION BY customer_id ORDER BY order_timestamp DESC

# COMMAND ----------

# MAGIC %md
# MAGIC **Componentes da window function:**
# MAGIC - `PARTITION BY`: Define os grupos (como GROUP BY, mas sem colapsar linhas)
# MAGIC - `ORDER BY`: Define a ordem dentro de cada grupo
# MAGIC - `ROW_NUMBER()`: Atribui um número sequencial a cada linha dentro do grupo

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.2 — RANK e DENSE_RANK

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Use RANK() e DENSE_RANK() para classificar clientes por quantidade de pedidos
# MAGIC -- Tabela: orders_volume
# MAGIC -- 1. Subquery: GROUP BY customer_id, COUNT(*) AS total_orders
# MAGIC -- 2. Outer: RANK() OVER (ORDER BY total_orders DESC)

# COMMAND ----------

# MAGIC %md
# MAGIC **Diferença entre RANK e DENSE_RANK:**
# MAGIC - `RANK()`: Deixa buracos na numeração em caso de empate (1, 2, 2, 4)
# MAGIC - `DENSE_RANK()`: Numeração contínua, sem buracos (1, 2, 2, 3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## C.3 — Soma acumulada e média móvel
# MAGIC
# MAGIC Estas funções são frequentemente usadas em relatórios financeiros e análise temporal.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Preparar dados diários a partir dos pedidos do volume
# MAGIC CREATE OR REPLACE TEMP VIEW daily_orders AS
# MAGIC SELECT
# MAGIC   date(order_timestamp) AS order_date,
# MAGIC   count(*) AS total_orders
# MAGIC FROM orders_volume
# MAGIC GROUP BY date(order_timestamp);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Calcule a soma acumulada e média móvel de 3 dias
# MAGIC -- Colunas: order_date, total_orders, cumulative_orders, moving_avg_3d
# MAGIC -- Dica: SUM(...) OVER (ORDER BY order_date ROWS BETWEEN ...)

# COMMAND ----------

# MAGIC %md
# MAGIC **Cláusulas de janela (window frames):**
# MAGIC - `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` — todas as linhas desde o início até à atual (soma acumulada)
# MAGIC - `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW` — janela de 3 linhas (média móvel de 3 períodos)
# MAGIC - `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` — janela de 7 dias (média móvel semanal)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte D — Agregações e Pivots

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.1 — GROUP BY com múltiplas agregações

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Agrupe pedidos (orders_volume) por dia com COUNT e COUNT DISTINCT
# MAGIC -- Colunas: date(order_timestamp) AS order_date, COUNT(*), COUNT(DISTINCT customer_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## D.2 — PIVOT: Transformar linhas em colunas
# MAGIC
# MAGIC O PIVOT transforma valores de uma coluna em nomes de colunas — passando de formato **longo** para formato **largo**.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Faça PIVOT das atualizações de estado por dia
# MAGIC -- Subquery: date(from_unixtime(status_timestamp)) AS status_date, order_status
# MAGIC -- PIVOT: COUNT(*) FOR order_status IN ('realizado', 'em preparação', 'a caminho', 'entregue', 'cancelado')

# COMMAND ----------

# MAGIC %md
# MAGIC **Como funciona o PIVOT:**
# MAGIC 1. A subquery define as colunas de agrupamento (`status_date`) e a coluna a pivotar (`order_status`)
# MAGIC 2. `COUNT(*)` é a função de agregação aplicada a cada combinação
# MAGIC 3. `FOR order_status IN (...)` lista os valores que se tornam nomes de coluna
# MAGIC 4. O resultado tem uma coluna por estado, com as contagens em cada dia

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte E — MERGE via DataFrame API
# MAGIC
# MAGIC No Exercício 1 usámos MERGE com SQL. Agora vamos fazer o mesmo com a API Python do Delta Lake.

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

# Dados de atualização
update_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

new_orders = [
    Row("ORD-008", "CUST-F", "Webcam",    89.00, "shipped"),   # update ORD-008 (se existir)
    Row("ORD-009", "CUST-G", "Speaker",   199.00, "completed"), # novo registo
]
updates_df = spark.createDataFrame(new_orders, update_schema)

# TODO: Execute MERGE usando a API DeltaTable
# 1. dt = DeltaTable.forName(spark, "orders_lab")
# 2. dt.alias("target").merge(updates_df.alias("source"), "target.order_id = source.order_id")
#    .whenMatchedUpdateAll()
#    .whenNotMatchedInsertAll()
#    .execute()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC **Vantagem da API Python:**
# MAGIC - Integra-se naturalmente em pipelines PySpark
# MAGIC - `whenMatchedUpdateAll()` / `whenNotMatchedInsertAll()` atualizam/inserem todas as colunas automaticamente
# MAGIC - Pode usar condições mais complexas: `.whenMatchedUpdate(condition="...", set={...})`

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte F — User Defined Functions (UDFs)
# MAGIC
# MAGIC As UDFs permitem estender o Spark com lógica personalizada em Python que pode ser usada em queries SQL.

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.1 — Criar uma UDF em Python

# COMMAND ----------

from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(returnType=StringType())
def classify_region(state):
    """Classifica o estado brasileiro por região"""
    # TODO: Implemente a UDF classify_region que classifica estados por região
    # Sul: RS, SC, PR
    # Sudeste: SP, RJ, MG, ES
    # Nordeste: BA, PE, CE, MA, PI, RN, PB, SE, AL
    # Norte: AM, PA, AC, RO, RR, AP, TO
    # Centro-Oeste: GO, MT, MS, DF
    pass

# Testar a UDF com DataFrames
df_customers = spark.table("customers_raw").filter("operation = 'INSERT'")
df_with_region = df_customers.select("customer_id", "name", "state", classify_region("state").alias("region"))
df_with_region.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## F.2 — Registar UDF para uso em SQL

# COMMAND ----------

# TODO: Registe a UDF com spark.udf.register("classify_region", classify_region)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Use classify_region(state) numa query GROUP BY para contar clientes por região

# COMMAND ----------

# MAGIC %md
# MAGIC **Notas sobre UDFs:**
# MAGIC - UDFs Python são mais lentas que funções nativas do Spark (serialização Python ↔ JVM)
# MAGIC - Para melhor desempenho, preferir funções nativas quando possível (`CASE WHEN`, `regexp_replace`, etc.)
# MAGIC - **Pandas UDFs** (`@pandas_udf`) oferecem melhor desempenho via Arrow para operações vetorizadas

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte G — Otimização de Performance

# COMMAND ----------

# MAGIC %md
# MAGIC ## G.1 — Z-ordering
# MAGIC
# MAGIC O **Z-ordering** reorganiza fisicamente os dados de uma tabela Delta para melhorar o desempenho de queries que filtram por colunas específicas.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Execute OPTIMIZE com ZORDER BY na coluna customer_id
# MAGIC -- Dica: OPTIMIZE orders_volume ZORDER BY (...)

# COMMAND ----------

# MAGIC %md
# MAGIC **Quando e como usar Z-ordering:**
# MAGIC - Escolher colunas com **alta cardinalidade** (muitos valores distintos)
# MAGIC - Usar colunas frequentemente presentes em filtros `WHERE`
# MAGIC - Combinar com colunas de join frequentes
# MAGIC - Limitado a **4 colunas** por ZORDER
# MAGIC - Executar após grandes cargas de dados, não após cada escrita
# MAGIC
# MAGIC **Liquid Clustering** é a evolução do Z-ordering — gere a organização automaticamente e de forma incremental. É a abordagem recomendada para novas tabelas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## G.2 — cache() vs persist()
# MAGIC
# MAGIC O caching permite manter DataFrames em memória para evitar recalcular operações dispendiosas.

# COMMAND ----------

# NOTA: cache() e persist() NÃO são suportados em Serverless compute.
# Em clusters clássicos (All-Purpose ou Job Clusters), funcionam assim:
#
# from pyspark import StorageLevel
#
# df = spark.table("orders_volume")
#
# # cache() — armazena em MEMORY_AND_DISK (predefinição)
# df.cache()
# df.count()  # Força a materialização do cache
# print("DataFrame em cache (MEMORY_AND_DISK)")
# df.unpersist()
#
# # persist() — permite escolher o nível de armazenamento
# df.persist(StorageLevel.MEMORY_ONLY)
# df.count()  # Força a materialização
# print("DataFrame persistido (MEMORY_ONLY)")
# df.unpersist()

# Em Serverless, o Databricks gere o caching automaticamente.
# Vamos demonstrar o conceito com explain() para ver o plano de execução:
df = spark.table("orders_volume")
df.filter("customer_id = 'CUST0001'").explain(True)
print("\nO plano de execução mostra como o Spark otimiza a query internamente.")

# COMMAND ----------

# MAGIC %md
# MAGIC **Diferença entre cache() e persist():**
# MAGIC
# MAGIC | Método | Nível de armazenamento | Quando usar |
# MAGIC |--------|----------------------|-------------|
# MAGIC | `cache()` | `MEMORY_AND_DISK` (fixo) | Uso geral, quando a memória é suficiente |
# MAGIC | `persist(level)` | Configurável | Quando precisa de controlo fino |
# MAGIC
# MAGIC **Níveis de armazenamento:**
# MAGIC - `MEMORY_ONLY` — Mais rápido, mas perde dados se a memória não for suficiente
# MAGIC - `MEMORY_AND_DISK` — Fallback para disco quando a memória enche (predefinição do cache)
# MAGIC - `DISK_ONLY` — Apenas disco, útil para DataFrames muito grandes
# MAGIC - `MEMORY_ONLY_SER` — Serializado em memória, usa menos memória mas mais CPU
# MAGIC
# MAGIC **Importante:** Sempre chamar `unpersist()` quando o DataFrame já não é necessário para libertar recursos.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Pontos-chave — Exercício 2
# MAGIC
# MAGIC - **Ingestão de dados**: `spark.read.json()`, `.csv()`, `.parquet()` com opções de formatação
# MAGIC - **Joins**: INNER, LEFT, ANTI + hint `BROADCAST` para tabelas pequenas
# MAGIC - **Window functions**: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `SUM() OVER()`
# MAGIC - **Médias móveis**: `ROWS BETWEEN N PRECEDING AND CURRENT ROW`
# MAGIC - **PIVOT**: Transforma valores de coluna em nomes de coluna
# MAGIC - **MERGE API**: `DeltaTable.forName().merge()` para upserts em Python
# MAGIC - **UDFs**: `@udf` + `spark.udf.register()` para uso em SQL
# MAGIC - **Z-ordering**: `OPTIMIZE ... ZORDER BY` para colunas frequentemente filtradas
# MAGIC - **cache() vs persist()**: `cache()` usa MEMORY_AND_DISK fixo; `persist()` permite escolher nível
# MAGIC
# MAGIC ## O que vem a seguir?
# MAGIC
# MAGIC No **Exercício 3**, vai construir **pipelines declarativos** com Lakeflow Spark Declarative Pipelines:
# MAGIC - Arquitetura medallion (Bronze, Silver, Gold)
# MAGIC - Qualidade de dados com expectations
# MAGIC - Processamento incremental com Auto Loader
