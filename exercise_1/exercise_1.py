# Databricks notebook source
# MAGIC %md
# MAGIC # Exercício 1: Delta Lake e Governança de Dados
# MAGIC
# MAGIC ## Objetivos de aprendizagem
# MAGIC No final deste exercício, será capaz de:
# MAGIC - Compreender o que é o Delta Lake e as suas principais características
# MAGIC - Criar tabelas Delta e executar operações DML (INSERT, UPDATE, MERGE)
# MAGIC - Utilizar Time Travel para consultar e restaurar versões anteriores dos dados
# MAGIC - Compreender Schema Enforcement e Schema Evolution
# MAGIC - Otimizar tabelas com OPTIMIZE e VACUUM
# MAGIC - Explorar o namespace de três níveis do Unity Catalog
# MAGIC - Aplicar controlo de acesso com GRANT e DENY
# MAGIC - Criar Dynamic Views para mascaramento de dados sensíveis
# MAGIC
# MAGIC ## Duração: ~40 minutos
# MAGIC
# MAGIC ## Pré-requisitos
# MAGIC - Ter executado o notebook **setup/setup.py**

# COMMAND ----------

# MAGIC %md
# MAGIC # Parte A — Delta Lake
# MAGIC
# MAGIC ## O que é o Delta Lake?
# MAGIC
# MAGIC **Delta Lake** é um formato de armazenamento aberto que constitui a base da arquitetura Lakehouse da Databricks. É uma camada de abstração sobre ficheiros Parquet que adiciona capacidades essenciais para dados fiáveis.
# MAGIC
# MAGIC ### Características principais:
# MAGIC
# MAGIC - **Transações ACID**: Garantia de consistência mesmo com múltiplos leitores/escritores concorrentes
# MAGIC - **Time Travel**: Consultar e restaurar versões anteriores dos dados
# MAGIC - **Schema Enforcement**: Impedir inserção de dados com schema incompatível
# MAGIC - **Schema Evolution**: Permitir evolução controlada do schema ao longo do tempo
# MAGIC - **Operações DML**: Suporte completo a UPDATE, DELETE, MERGE (impossível com Parquet puro)
# MAGIC - **Processamento unificado**: Batch e streaming na mesma tabela
# MAGIC - **OPTIMIZE & VACUUM**: Manutenção automática para desempenho ótimo
# MAGIC
# MAGIC ### Como funciona?
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────┐
# MAGIC │              Delta Table                     │
# MAGIC │                                             │
# MAGIC │   _delta_log/          data/                │
# MAGIC │   ├── 00.json          ├── part-001.parquet │
# MAGIC │   ├── 01.json          ├── part-002.parquet │
# MAGIC │   └── 02.json          └── part-003.parquet │
# MAGIC │                                             │
# MAGIC │   Transaction Log      Ficheiros de dados   │
# MAGIC │   (JSON/Checkpoint)    (Parquet)            │
# MAGIC └─────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC O **transaction log** (`_delta_log/`) regista cada operação como um ficheiro JSON. É isto que permite ACID, Time Travel e auditoria completa.

# COMMAND ----------

# MAGIC %md
# MAGIC ## A. Configuração do ambiente

# COMMAND ----------

import re

current_user = spark.sql("SELECT current_user()").collect()[0][0]
username = current_user.split("@")[0]
clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())

catalog_name = f"ipiranga_workshop_{clean_username}"

# Usar o catálogo criado pelo setup
spark.sql(f"USE CATALOG {catalog_name}")
spark.sql(f"USE SCHEMA default")

print(f"Catálogo ativo: {catalog_name}")
print(f"Schema ativo: {catalog_name}.default")

# COMMAND ----------

# MAGIC %md
# MAGIC ## B. Explorar os dados de exemplo

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar os detalhes da tabela
# MAGIC DESCRIBE EXTENDED orders_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC ## C. Explorar o Transaction Log
# MAGIC
# MAGIC O **transaction log** regista cada operação na tabela. Cada escrita, atualização ou eliminação cria uma nova versão.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY orders_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC **Verificação:** Deve ver a versão 0 com a operação `CREATE OR REPLACE TABLE AS SELECT`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## D. Operações DML
# MAGIC
# MAGIC Uma das grandes vantagens do Delta Lake sobre Parquet simples é o suporte completo a operações DML: UPDATE, DELETE, INSERT e MERGE.

# COMMAND ----------

# MAGIC %md
# MAGIC ### D.1 — UPDATE

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Altere o estado do pedido ORD-003 de 'pending' para 'completed'
# MAGIC -- Dica: UPDATE orders_lab SET ... WHERE ...

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ### D.2 — INSERT

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Insira um novo pedido com os valores: 'ORD-006', 'CUST-D', 'Keyboard', 120.00, 'completed'
# MAGIC -- Dica: INSERT INTO orders_lab VALUES (...)

# COMMAND ----------

# MAGIC %md
# MAGIC ### D.3 — MERGE (Upsert)
# MAGIC
# MAGIC O MERGE combina INSERT e UPDATE numa única operação atómica. É essencial para cenários de CDC e dados que chegam com atualizações e novos registos misturados.

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

updates_data = [
    Row("ORD-005", "CUST-B", "Monitor", 600.00, "completed"),   # update: cancelled -> completed
    Row("ORD-007", "CUST-E", "Mouse",    45.00, "completed"),   # novo registo
]
updates_df = spark.createDataFrame(updates_data, schema)
updates_df.createOrReplaceTempView("order_updates")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Escreva um MERGE INTO que atualiza ORD-005 e insere ORD-007
# MAGIC -- Dica: MERGE INTO orders_lab AS target USING order_updates AS source ON ...
# MAGIC -- WHEN MATCHED THEN UPDATE SET ...
# MAGIC -- WHEN NOT MATCHED THEN INSERT ...

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ### D.4 — Verificar o histórico após DML

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY orders_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC **Verificação:** Deve ver agora 4 versões:
# MAGIC - Versão 0: `CREATE OR REPLACE TABLE AS SELECT` (criação)
# MAGIC - Versão 1: `UPDATE` (alterar estado)
# MAGIC - Versão 2: `WRITE` (insert)
# MAGIC - Versão 3: `MERGE` (upsert)

# COMMAND ----------

# MAGIC %md
# MAGIC ## E. Time Travel
# MAGIC
# MAGIC O Delta Lake guarda o histórico de todas as versões da tabela. Pode consultar qualquer versão anterior sem necessidade de backups!
# MAGIC
# MAGIC ### Casos de uso:
# MAGIC - Auditoria e conformidade regulamentar
# MAGIC - Reprodução de resultados de machine learning
# MAGIC - Recuperação de erros (rollback)
# MAGIC
# MAGIC ### Formas de consultar versões anteriores:
# MAGIC - `VERSION AS OF <número>` — consultar por número de versão
# MAGIC - `TIMESTAMP AS OF <data>` — consultar por data/hora

# COMMAND ----------

# MAGIC %md
# MAGIC ### E.1 — Consultar uma versão anterior

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Consulte a versão 0 da tabela orders_lab
# MAGIC -- Dica: SELECT * FROM orders_lab VERSION AS OF ...

# COMMAND ----------

# MAGIC %md
# MAGIC **Verificação:** Deve ver apenas 5 pedidos, com ORD-003 no estado `pending` e ORD-005 no estado `cancelled`.

# COMMAND ----------

# MAGIC %md
# MAGIC ### E.2 — Comparar versões

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Compare o estado atual de ORD-003 e ORD-005 com a versão 0
# MAGIC -- Dica: Use UNION ALL para combinar a versão atual com VERSION AS OF 0

# COMMAND ----------

# MAGIC %md
# MAGIC ### E.3 — Restaurar uma versão anterior

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Restaure a tabela para a versão 0
# MAGIC -- Dica: RESTORE TABLE orders_lab TO VERSION AS OF ...

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar o resultado
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC **Verificação:** A tabela deve ter apenas os 5 pedidos originais. ORD-003 deve estar de volta a `pending`, ORD-005 de volta a `cancelled`, e ORD-006/ORD-007 devem ter desaparecido.

# COMMAND ----------

# MAGIC %md
# MAGIC ## F. Schema Enforcement e Schema Evolution
# MAGIC
# MAGIC O Delta Lake protege a integridade dos dados através de dois mecanismos:
# MAGIC
# MAGIC - **Schema Enforcement** (validação na escrita): rejeita dados com schema incompatível
# MAGIC - **Schema Evolution** (evolução controlada): permite adicionar colunas novas de forma segura

# COMMAND ----------

# MAGIC %md
# MAGIC ### F.1 — Schema Enforcement
# MAGIC
# MAGIC Tentar inserir dados com um schema diferente resulta em erro. Isto protege contra corrupção acidental dos dados.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

wrong_schema = StructType([
    StructField("order_id", StringType()),
    StructField("quantity", IntegerType()),    # coluna que não existe na tabela
    StructField("discount", StringType()),     # coluna que não existe na tabela
])

bad_data = [Row("ORD-100", 5, "10%")]
bad_df = spark.createDataFrame(bad_data, wrong_schema)

try:
    bad_df.write.format("delta").mode("append").saveAsTable("orders_lab")
    print("Escrita bem-sucedida (inesperado)")
except Exception as e:
    print(f"Schema Enforcement em ação!\n\nErro: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### F.2 — Schema Evolution
# MAGIC
# MAGIC Quando **pretendemos** adicionar novas colunas, usamos a opção `mergeSchema` para permitir a evolução controlada do schema.

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType

evolution_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
    StructField("delivery_region", StringType()),  # nova coluna
])

new_data = [Row("ORD-008", "CUST-F", "Webcam", 89.00, "completed", "Norte")]
new_df = spark.createDataFrame(new_data, evolution_schema)

# TODO: Insira dados com a nova coluna 'delivery_region' usando mergeSchema
# Dica: new_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("orders_lab")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar que a nova coluna foi adicionada
# MAGIC SELECT * FROM orders_lab ORDER BY order_id;

# COMMAND ----------

# MAGIC %md
# MAGIC **Verificação:** A tabela agora inclui a coluna `delivery_region`. Os pedidos anteriores terão `NULL` nessa coluna, enquanto ORD-008 terá o valor `Norte`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## G. OPTIMIZE e VACUUM
# MAGIC
# MAGIC Em ambientes de produção, múltiplas escritas criam muitos ficheiros pequenos. O **OPTIMIZE** compacta-os em ficheiros maiores para melhorar o desempenho das queries. O **VACUUM** remove ficheiros antigos que já não são necessários.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Execute OPTIMIZE na tabela orders_lab
# MAGIC -- Dica: OPTIMIZE orders_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC ### VACUUM
# MAGIC
# MAGIC O VACUUM remove ficheiros de dados antigos que já não são referenciados pela versão atual da tabela.
# MAGIC
# MAGIC **Atenção:** Após o VACUUM, o Time Travel para versões anteriores ao período de retenção deixa de funcionar!
# MAGIC
# MAGIC ```sql
# MAGIC -- Limpar ficheiros antigos (retenção predefinida: 7 dias)
# MAGIC VACUUM orders_lab;
# MAGIC
# MAGIC -- Para demonstração (NÃO usar em produção sem compreender o impacto):
# MAGIC -- SET spark.databricks.delta.retentionDurationCheck.enabled = false;
# MAGIC -- VACUUM orders_lab RETAIN 0 HOURS;
# MAGIC ```
# MAGIC
# MAGIC **Nota:** Em Unity Catalog, a **Predictive Optimization** pode gerir OPTIMIZE e VACUUM automaticamente, eliminando a necessidade de manutenção manual.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pontos-chave — Parte A
# MAGIC
# MAGIC - **Formato Delta** é o formato predefinido em Databricks, baseado em Parquet + transaction log
# MAGIC - **Operações DML** (UPDATE, INSERT, MERGE) permitem manipulação completa dos dados
# MAGIC - **Transaction log** regista cada operação, garantindo transações ACID e auditoria
# MAGIC - **Time Travel** permite consultar e restaurar qualquer versão anterior dos dados
# MAGIC - **Schema Enforcement** protege contra inserção de dados com schema incompatível
# MAGIC - **Schema Evolution** permite adicionar colunas novas de forma controlada com `mergeSchema`
# MAGIC - **OPTIMIZE** compacta ficheiros pequenos para melhor desempenho
# MAGIC - **VACUUM** remove ficheiros antigos para poupar armazenamento

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Parte B — Governança de Dados com Unity Catalog
# MAGIC
# MAGIC O **Unity Catalog** é a solução de governança unificada da Databricks que permite gerir permissões, auditar acessos e proteger dados sensíveis numa única plataforma.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.1 — Namespace de três níveis
# MAGIC
# MAGIC O Unity Catalog organiza todos os dados num namespace hierárquico de três níveis:
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────┐
# MAGIC │  Unity Catalog                               │
# MAGIC │                                             │
# MAGIC │  Catálogo (catalog)                         │
# MAGIC │  └── Schema (database)                      │
# MAGIC │      └── Tabela / View / Volume / Função    │
# MAGIC │                                             │
# MAGIC │  Exemplo: ipiranga_workshop_user.silver.orders_clean │
# MAGIC │           ─────────────────── ────── ──────────────  │
# MAGIC │           catálogo            schema tabela          │
# MAGIC └─────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC Isto permite:
# MAGIC - **Isolamento**: Cada equipa ou projeto pode ter o seu próprio catálogo
# MAGIC - **Governança centralizada**: Permissões aplicadas a qualquer nível da hierarquia
# MAGIC - **Descoberta**: Todos os dados visíveis no Catalog Explorer
# MAGIC
# MAGIC ### Diferença do Hive Metastore:
# MAGIC - Hive: namespace de dois níveis (database.table)
# MAGIC - Unity Catalog: namespace de três níveis (catalog.schema.table)
# MAGIC - Unity Catalog suporta políticas de acesso fino, linhagem e auditoria

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Listar todos os catálogos acessíveis
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Liste todos os schemas no seu catálogo
# MAGIC -- Dica: SHOW SCHEMAS;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Liste todas as tabelas no schema default
# MAGIC -- Dica: SHOW TABLES IN default;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.2 — Controlo de acesso com GRANT e DENY
# MAGIC
# MAGIC O Unity Catalog usa um modelo de permissões baseado em SQL:
# MAGIC
# MAGIC - **GRANT**: Conceder permissões a um utilizador ou grupo
# MAGIC - **DENY**: Negar explicitamente permissões (tem precedência sobre GRANT)
# MAGIC - **REVOKE**: Remover permissões previamente concedidas
# MAGIC
# MAGIC ### Hierarquia de permissões:
# MAGIC - Permissões concedidas num nível superior propagam-se para níveis inferiores
# MAGIC - **DENY tem precedência sobre GRANT** — mesmo que um utilizador tenha GRANT por pertencer a um grupo, um DENY explícito bloqueia o acesso
# MAGIC
# MAGIC ### Tipos de permissões comuns:
# MAGIC - `USAGE` — necessário para aceder a um schema ou catálogo
# MAGIC - `SELECT` — ler dados de tabelas e views
# MAGIC - `MODIFY` — inserir, atualizar e eliminar dados
# MAGIC - `CREATE TABLE` — criar tabelas num schema
# MAGIC - `ALL PRIVILEGES` — todas as permissões

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Conceda USAGE no schema governance a todos os utilizadores
# MAGIC -- Dica: GRANT USAGE ON SCHEMA governance TO `account users`;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Verifique as permissões atribuídas
# MAGIC -- Dica: SHOW GRANTS ON SCHEMA governance;

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.3 — Dynamic Views para mascaramento de dados
# MAGIC
# MAGIC As **Dynamic Views** permitem implementar:
# MAGIC - **Row-level security**: Filtrar linhas com base no utilizador
# MAGIC - **Column-level security**: Mascarar valores sensíveis (PII)
# MAGIC
# MAGIC Utilizam funções de contexto como:
# MAGIC - `current_user()` — retorna o email do utilizador atual
# MAGIC - `is_account_group_member('grupo')` — verifica se o utilizador pertence a um grupo
# MAGIC
# MAGIC ### Exemplo prático:
# MAGIC Vamos criar uma view que mascara informações pessoais (nome, email) para utilizadores que não pertencem ao grupo `admins`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Crie uma Dynamic View 'governance.customers_masked' que:
# MAGIC -- 1. Mostre customer_id, city, state sem máscara
# MAGIC -- 2. Mascare 'name' com '***PROTEGIDO***' para não-admins
# MAGIC -- 3. Mascare 'email' parcialmente para não-admins
# MAGIC -- Dica: Use CASE WHEN is_account_group_member('admins') THEN ... ELSE ... END

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Consultar a view mascarada
# MAGIC SELECT * FROM governance.customers_masked LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC **O que observar:**
# MAGIC - Se pertencer ao grupo `admins`: verá os dados completos
# MAGIC - Se NÃO pertencer: verá `***PROTEGIDO***` no nome e email mascarado (ex: `c***@exemplo.com.br`)
# MAGIC
# MAGIC Agora, concedemos acesso à view mascarada mas negamos acesso direto à tabela de origem:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- TODO: Conceda SELECT na view governance.customers_masked a todos os utilizadores
# MAGIC -- Dica: GRANT SELECT ON VIEW governance.customers_masked TO `account users`;

# COMMAND ----------

# MAGIC %md
# MAGIC **Resultado:** Os utilizadores podem consultar `governance.customers_masked` (com dados mascarados) mas não conseguem aceder diretamente a `default.customers_raw` sem permissões explícitas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.4 — Linhagem de dados
# MAGIC
# MAGIC O Unity Catalog rastreia automaticamente a **linhagem de dados** — de onde vieram os dados e para onde vão.
# MAGIC
# MAGIC ### Como explorar a linhagem:
# MAGIC
# MAGIC 1. No menu lateral, clique em **Catalog**
# MAGIC 2. Navegue até ao seu catálogo → `default` → `customers_raw`
# MAGIC 3. Clique no separador **Lineage**
# MAGIC 4. Verá um diagrama mostrando:
# MAGIC    - **Upstream**: De onde a tabela recebe dados
# MAGIC    - **Downstream**: Que views ou tabelas dependem desta tabela
# MAGIC
# MAGIC A linhagem é capturada ao nível de **coluna** — pode ver exatamente que colunas de origem alimentam cada coluna de destino.
# MAGIC
# MAGIC **Exercício visual:** Navegue no Catalog Explorer e observe a linhagem entre `default.customers_raw` e `governance.customers_masked`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## B.5 — Auditoria
# MAGIC
# MAGIC A auditoria permite saber **quem acessou que dados e quando**. O Delta Lake oferece auditoria ao nível da tabela através do histórico de versões.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- O DESCRIBE HISTORY funciona como trilho de auditoria
# MAGIC -- Mostra quem fez o quê, quando e que versão resultou
# MAGIC DESCRIBE HISTORY orders_lab;

# COMMAND ----------

# MAGIC %md
# MAGIC **Nota sobre edições Premium/Enterprise:**
# MAGIC
# MAGIC Em workspaces com edições superiores, existe a tabela `system.access.audit` que oferece auditoria completa de todo o workspace:
# MAGIC
# MAGIC ```sql
# MAGIC -- Exemplo (requer Premium/Enterprise):
# MAGIC -- SELECT * FROM system.access.audit
# MAGIC -- WHERE action_name = 'getTable'
# MAGIC --   AND request_params.full_name_arg LIKE '%orders_lab%'
# MAGIC --   AND event_date >= current_date() - INTERVAL 30 DAYS
# MAGIC -- ORDER BY event_time DESC;
# MAGIC ```
# MAGIC
# MAGIC No Free Edition, o `DESCRIBE HISTORY` de cada tabela Delta serve como alternativa eficaz para auditoria ao nível da tabela.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pontos-chave — Parte B
# MAGIC
# MAGIC - **Namespace de 3 níveis** (catálogo.schema.tabela) organiza e isola dados
# MAGIC - **GRANT** concede permissões, **DENY** nega (e tem precedência sobre GRANT)
# MAGIC - **REVOKE** remove permissões previamente atribuídas
# MAGIC - **Dynamic Views** implementam row-level e column-level security com funções de contexto
# MAGIC - **Mascaramento de dados** protege PII através de CASE + `is_account_group_member()`
# MAGIC - **Linhagem de dados** é rastreada automaticamente pelo Unity Catalog
# MAGIC - **Auditoria** disponível via `DESCRIBE HISTORY` (tabela) ou `system.access.audit` (workspace)
# MAGIC
# MAGIC ## O que vem a seguir?
# MAGIC
# MAGIC No **Exercício 2**, vai usar Spark SQL e Python para realizar transformações avançadas:
# MAGIC - Ingestão de múltiplas fontes (JSON, CSV, Parquet)
# MAGIC - Joins, window functions, agregações e pivots
# MAGIC - Criação de UDFs em Python
# MAGIC - Otimização com Z-ordering e caching

# COMMAND ----------

# MAGIC %md
# MAGIC ## Opcional: Limpar recursos deste exercício
# MAGIC
# MAGIC **IMPORTANTE:** Não execute esta célula durante o workshop — os dados são necessários para os exercícios seguintes.

# COMMAND ----------

# # Descomente as linhas abaixo APENAS no final do workshop para limpar
# import re
# current_user = spark.sql("SELECT current_user()").collect()[0][0]
# username = current_user.split("@")[0]
# clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())
# catalog_name = f"ipiranga_workshop_{clean_username}"
#
# spark.sql(f"DROP CATALOG IF EXISTS {catalog_name} CASCADE")
# print(f"Catálogo eliminado: {catalog_name}")
