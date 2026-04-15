# Databricks notebook source
# MAGIC %md
# MAGIC # Exercício 4: Change Data Capture e Produção
# MAGIC
# MAGIC ## Objetivos de aprendizagem
# MAGIC No final deste exercício, será capaz de:
# MAGIC - Implementar Change Data Capture (CDC) com AUTO CDC INTO
# MAGIC - Compreender dimensões de alteração lenta SCD Type 1
# MAGIC - Tratar operações INSERT, UPDATE e DELETE automaticamente
# MAGIC - Adicionar novas fontes de dados a um pipeline existente
# MAGIC - Agendar pipelines para produção
# MAGIC - Aplicar boas práticas de produção
# MAGIC
# MAGIC ## Duração: ~45 minutos
# MAGIC
# MAGIC ## Pré-requisitos
# MAGIC - Ter concluído o Exercício 3: Lakeflow Declarative Pipelines
# MAGIC - Ter o pipeline do Exercício 3 pronto

# COMMAND ----------

# MAGIC %md
# MAGIC ## O que é Change Data Capture (CDC)?
# MAGIC
# MAGIC **Change Data Capture** é um padrão para acompanhar alterações aos dados ao longo do tempo. Em vez de substituir tabelas inteiras, o CDC captura alterações individuais (INSERT, UPDATE, DELETE) e aplica-as incrementalmente.
# MAGIC
# MAGIC ### Casos de uso reais:
# MAGIC
# MAGIC - **Dados mestres de clientes**: Acompanhar alterações a informação do cliente (morada, email, estado)
# MAGIC - **Catálogo de produtos**: Manter detalhes atuais de produtos, preços, disponibilidade
# MAGIC - **Registos de colaboradores**: Manter dados de RH atuais e opcionalmente preservar histórico
# MAGIC - **Gestão de inventário**: Acompanhar níveis de stock em tempo real com alterações
# MAGIC
# MAGIC ### Abordagem tradicional (MERGE manual):
# MAGIC
# MAGIC ```sql
# MAGIC MERGE INTO target_table
# MAGIC USING source_stream
# MAGIC ON target_table.id = source_stream.id
# MAGIC WHEN MATCHED AND source_stream.operation = 'UPDATE'
# MAGIC   THEN UPDATE SET *
# MAGIC WHEN MATCHED AND source_stream.operation = 'DELETE'
# MAGIC   THEN DELETE
# MAGIC WHEN NOT MATCHED AND source_stream.operation = 'INSERT'
# MAGIC   THEN INSERT *
# MAGIC ```
# MAGIC
# MAGIC **Problemas:**
# MAGIC - Lógica SQL complexa
# MAGIC - É preciso tratar eventos fora de ordem manualmente
# MAGIC - É preciso gerir deduplicação
# MAGIC - Afinação de desempenho necessária
# MAGIC
# MAGIC ### Abordagem Lakeflow AUTO CDC:
# MAGIC
# MAGIC ```sql
# MAGIC CREATE FLOW customers_cdc AS
# MAGIC AUTO CDC INTO target_table
# MAGIC FROM STREAM source_table
# MAGIC   KEYS (customer_id)
# MAGIC   SEQUENCE BY timestamp
# MAGIC   STORED AS SCD TYPE 1
# MAGIC ```
# MAGIC
# MAGIC **Benefícios:**
# MAGIC - Declarativo — basta especificar o que quer
# MAGIC - Ordenação automática de eventos
# MAGIC - Deduplicação integrada
# MAGIC - Desempenho otimizado
# MAGIC - Trata dados que chegam atrasados

# COMMAND ----------

# MAGIC %md
# MAGIC ## A. Compreender SCD Type 1 vs Type 2
# MAGIC
# MAGIC ### SCD Type 1: Apenas estado atual
# MAGIC
# MAGIC Sobrescreve valores antigos com novos. Apenas o estado atual é mantido.
# MAGIC
# MAGIC **Exemplo:**
# MAGIC ```
# MAGIC Insert inicial:
# MAGIC   customer_id='C001', name='John Doe', email='john@example.com'
# MAGIC
# MAGIC Após Update:
# MAGIC   customer_id='C001', name='John Smith', email='john.smith@example.com'
# MAGIC   (valores antigos são perdidos)
# MAGIC
# MAGIC Após Delete:
# MAGIC   (linha é removida da tabela)
# MAGIC ```
# MAGIC
# MAGIC **Usar quando:**
# MAGIC - O histórico não importa
# MAGIC - Armazenamento/desempenho é crítico
# MAGIC - Apenas o estado atual é necessário para análise
# MAGIC
# MAGIC ### SCD Type 2: Rastreio histórico
# MAGIC
# MAGIC Preserva histórico criando novas linhas para cada alteração com timestamps de início/fim.
# MAGIC
# MAGIC **Exemplo:**
# MAGIC ```
# MAGIC Insert inicial:
# MAGIC   customer_id='C001', name='John Doe', email='john@example.com'
# MAGIC   __START_AT='2024-01-01', __END_AT=NULL, __CURRENT=true
# MAGIC
# MAGIC Após Update:
# MAGIC   Linha 1 (antiga): __END_AT='2024-02-01', __CURRENT=false
# MAGIC   Linha 2 (nova): name='John Smith', __START_AT='2024-02-01', __CURRENT=true
# MAGIC ```
# MAGIC
# MAGIC **Usar quando:**
# MAGIC - É necessário trilho de auditoria
# MAGIC - É necessária análise histórica
# MAGIC - Conformidade exige rastreio de alterações
# MAGIC
# MAGIC **Neste exercício**: Usaremos SCD Type 1 por simplicidade

# COMMAND ----------

# MAGIC %md
# MAGIC ## B. Rever o código do pipeline CDC de clientes
# MAGIC
# MAGIC Antes de o adicionar ao seu pipeline, vamos entender o ficheiro `customers_pipeline.sql`.
# MAGIC
# MAGIC ### Passo 1: Abrir o ficheiro
# MAGIC
# MAGIC 1. No seu workspace, navegue até à pasta **exercise_4**
# MAGIC 2. Abra **customers_pipeline.sql**
# MAGIC 3. Reveja a estrutura
# MAGIC
# MAGIC ### Componentes principais:
# MAGIC
# MAGIC #### 1. Camada Bronze — Eventos CDC brutos
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze.customers_raw
# MAGIC AS
# MAGIC SELECT *, current_timestamp() AS processing_time
# MAGIC FROM STREAM read_files("${source}/customers", format => 'json');
# MAGIC ```
# MAGIC
# MAGIC #### 2. Camada Bronze — Validação de qualidade
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE bronze.customers_clean
# MAGIC   (
# MAGIC     CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
# MAGIC     CONSTRAINT valid_operation EXPECT (operation IS NOT NULL) ON VIOLATION DROP ROW,
# MAGIC     CONSTRAINT valid_email EXPECT (rlike(email, '...') OR operation = 'DELETE')
# MAGIC   )
# MAGIC ```
# MAGIC
# MAGIC **Crítico:** Validar sempre os dados CDC ANTES de aplicar alterações!
# MAGIC
# MAGIC #### 3. Camada Silver — Tabela de destino
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE silver.customers;
# MAGIC ```
# MAGIC
# MAGIC #### 4. CREATE FLOW — A magia do CDC
# MAGIC
# MAGIC ```sql
# MAGIC CREATE FLOW customers_cdc_flow AS
# MAGIC AUTO CDC INTO silver.customers
# MAGIC FROM STREAM bronze.customers_clean
# MAGIC   KEYS (customer_id)
# MAGIC   APPLY AS DELETE WHEN operation = 'DELETE'
# MAGIC   SEQUENCE BY timestamp_datetime
# MAGIC   COLUMNS * EXCEPT (timestamp, _rescued_data, operation, ...)
# MAGIC   STORED AS SCD TYPE 1;
# MAGIC ```

# COMMAND ----------

# TODO: Abra exercise_4/customers_pipeline.sql e responda:
# 1. Que coluna é usada como KEYS no AUTO CDC INTO?
# 2. Que acontece quando operation = 'DELETE'?
# 3. Que tipo de SCD é utilizado (1 ou 2)?

# COMMAND ----------

# MAGIC %md
# MAGIC ## C. Compreender as cláusulas AUTO CDC
# MAGIC
# MAGIC ### KEYS (customer_id)
# MAGIC Define a(s) chave(s) primária(s) para fazer matching de registos.
# MAGIC
# MAGIC ### SEQUENCE BY timestamp_datetime
# MAGIC Determina a ordem de aplicação das alterações. Eventos fora de ordem são reordenados automaticamente.
# MAGIC
# MAGIC ### APPLY AS DELETE WHEN operation = 'DELETE'
# MAGIC Especifica que registos disparam eliminações na tabela de destino.
# MAGIC
# MAGIC ### COLUMNS * EXCEPT (...)
# MAGIC Seleciona que colunas incluir na tabela de destino. Exclui metadados CDC.
# MAGIC
# MAGIC ### STORED AS SCD TYPE 1
# MAGIC Define como o histórico é tratado:
# MAGIC - `SCD TYPE 1`: Apenas estado atual (sobrescreve)
# MAGIC - `SCD TYPE 2`: Mantém histórico com datas de início/fim

# COMMAND ----------

# MAGIC %md
# MAGIC ## D. Adicionar o pipeline de clientes ao pipeline existente
# MAGIC
# MAGIC ### Passo 1: Mover o ficheiro
# MAGIC
# MAGIC 1. No browser de ficheiros do workspace, localize **exercise_4/customers_pipeline.sql**
# MAGIC 2. **Arraste e largue** (ou corte/cole) o ficheiro para a pasta **transformations/**
# MAGIC 3. Confirme que o ficheiro está agora na pasta transformations
# MAGIC
# MAGIC ### Passo 2: Abrir o seu pipeline
# MAGIC
# MAGIC 1. Volte ao seu pipeline do Exercício 3
# MAGIC 2. Consulte o **Pipeline** tab na left sidebar
# MAGIC 3. Deve ver agora **dois ficheiros**:
# MAGIC    - orders_pipeline.sql
# MAGIC    - customers_pipeline.sql

# COMMAND ----------

# MAGIC %md
# MAGIC ## E. Executar o pipeline com CDC
# MAGIC
# MAGIC ### Passo 1: Iniciar o pipeline
# MAGIC
# MAGIC 1. Clique em **Run pipeline** na toolbar
# MAGIC 2. Observe o pipeline graph durante a execução
# MAGIC
# MAGIC ### Passo 2: Observar o processamento CDC
# MAGIC
# MAGIC **No Pipeline Graph:**
# MAGIC
# MAGIC 1. **bronze.customers_raw**: 27 registos (20 INSERTs + 5 UPDATEs + 2 DELETEs)
# MAGIC 2. **bronze.customers_clean**: 27 registos (todos validados)
# MAGIC 3. **silver.customers**: **18 registos** (estado atual)
# MAGIC    - 20 inserts - 2 deletes = 18 clientes finais
# MAGIC    - 5 foram atualizados (mesma contagem, valores alterados)

# COMMAND ----------

# MAGIC %md
# MAGIC ## F. Consultar os resultados CDC

# COMMAND ----------

import re
current_user = spark.sql("SELECT current_user()").collect()[0][0]
username = current_user.split("@")[0]
clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())
catalog_name = f"ipiranga_workshop_{clean_username}"

spark.sql(f"USE CATALOG {catalog_name}")
print(f"A usar catálogo: {catalog_name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Consulte o estado atual dos clientes em silver.customers
# MAGIC -- Ordene por customer_id

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Verifique as contagens de registos em customers_raw, customers_clean e customers (estado atual)
# MAGIC -- Use UNION ALL

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Encontre os clientes cujo email foi atualizado
# MAGIC -- Dica: WHERE email LIKE 'novoemail%'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Verifique que os clientes eliminados já não existem em silver.customers
# MAGIC -- Dica: Use EXCEPT entre os DELETE da bronze e os IDs da silver

# COMMAND ----------

# MAGIC %md
# MAGIC ## G. Agendar o pipeline para produção
# MAGIC
# MAGIC ### Passo 1: Agendar com Lakeflow Jobs
# MAGIC
# MAGIC 1. Selecione o ícone **Schedule** no canto superior esquerdo do **Pipeline** tab
# MAGIC 2. Selecione **Add Schedule**
# MAGIC 3. Job Name: `SDP Workshop - {user_name}`
# MAGIC 4. Selecione **Simple**
# MAGIC 5. Selecione Schedule Every `1` `Day`
# MAGIC 6. Mantenha `Performance Optimized` assinalado
# MAGIC 7. Selecione **Create**
# MAGIC 8. Selecione o hyperlink para o seu novo job
# MAGIC
# MAGIC Está agora no canvas Lakeflow Jobs. Todos os pipelines SDP são orquestrados com Lakeflow Jobs, o que significa que podem ser combinados com outros tipos de tarefas e aproveitar funcionalidades de orquestração como notificações, retries e metric thresholds.
# MAGIC
# MAGIC ### Passo 2: Executar e monitorizar
# MAGIC
# MAGIC 1. Selecione **Run now**
# MAGIC 2. Monitorize a execução no Runs tab
# MAGIC 3. Em **Jobs & Pipelines** > Runs, verá os pipelines agendados numa lista unificada
# MAGIC
# MAGIC ### Nota sobre Jobs Multi-Task:
# MAGIC
# MAGIC O Lakeflow Jobs suporta **múltiplas tarefas com dependências**:
# MAGIC - Pode adicionar tarefas de notebook, pipeline, SQL e mais
# MAGIC - As dependências definem a ordem de execução (a tarefa B só executa se A for bem-sucedida)
# MAGIC - Configurar notificações por email ou webhook em caso de falha
# MAGIC - Definir timeouts e retries automáticos

# COMMAND ----------

# MAGIC %md
# MAGIC ## H. Pontos-chave — Exercício 4
# MAGIC
# MAGIC - **AUTO CDC INTO** simplifica Change Data Capture com sintaxe declarativa
# MAGIC - **SCD Type 1** mantém o estado atual, Type 2 preserva histórico
# MAGIC - **KEYS** define a chave primária para matching de registos
# MAGIC - **SEQUENCE BY** garante a ordem correta de eventos fora de ordem
# MAGIC - **APPLY AS DELETE WHEN** especifica a condição de eliminação
# MAGIC - **Pipelines multi-ficheiro** descobrem e orquestram dependências automaticamente
# MAGIC - **Agendamento para produção** permite processamento de dados automatizado e fiável
# MAGIC - **Data quality expectations** devem ser validadas ANTES de aplicar CDC
# MAGIC - **Lakeflow Jobs** orquestra pipelines com dependências, notificações e retries

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fim do Workshop
# MAGIC
# MAGIC Parabéns! Concluiu o workshop Data Engineering Ipiranga!
# MAGIC
# MAGIC ### O que aprendeu:
# MAGIC
# MAGIC 1. **Delta Lake**: Transações ACID, Time Travel, Schema Enforcement/Evolution, OPTIMIZE
# MAGIC 2. **Governança de Dados**: Namespace 3 níveis, GRANT/DENY, Dynamic Views, data masking
# MAGIC 3. **ELT com Spark**: Ingestão multi-formato, joins, window functions, pivots, UDFs, Z-ordering
# MAGIC 4. **Lakeflow Pipelines**: Arquitetura medallion, qualidade de dados, processamento incremental
# MAGIC 5. **CDC e Produção**: AUTO CDC INTO, SCD Type 1, agendamento com Lakeflow Jobs
# MAGIC
# MAGIC Obrigado por participar!

# COMMAND ----------

# MAGIC %md
# MAGIC ## Opcional: Limpar recursos do workshop
# MAGIC
# MAGIC **IMPORTANTE:** Só execute esta célula se quiser remover completamente todos os recursos do workshop.

# COMMAND ----------

# Descomente as linhas abaixo para limpar todos os recursos do workshop

# import re
# current_user = spark.sql("SELECT current_user()").collect()[0][0]
# username = current_user.split("@")[0]
# clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())
# catalog_name = f"ipiranga_workshop_{clean_username}"
#
# print(f"AVISO: Prestes a eliminar o catálogo: {catalog_name}")
# print("Isto irá remover TODOS os dados, tabelas e volumes do workshop!")
# print("\nDescomente a linha DROP CATALOG abaixo para prosseguir...")
#
# # Descomente esta linha para eliminar de facto:
# # spark.sql(f"DROP CATALOG IF EXISTS {catalog_name} CASCADE")
# # print(f"Catálogo eliminado: {catalog_name}")
# # print("Limpeza do workshop concluída!")
