-------------------------------------------------------
-- ORDERS PIPELINE
-- Lakeflow Spark Declarative Pipelines
-------------------------------------------------------
-- Este ficheiro faz parte de um projeto de pipeline multi-ficheiro.
-- O pipeline editor descobre e combina automaticamente
-- todos os ficheiros SQL do seu pipeline.
-------------------------------------------------------

-------------------------------------------------------
-- CAMADA BRONZE: Ingerir dados JSON brutos
-------------------------------------------------------
-- Ingerir ficheiros JSON incrementalmente do cloud storage
-- usando Auto Loader para processamento eficiente de ficheiros
-------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE bronze.orders
  COMMENT "Dados de pedidos brutos ingeridos de ficheiros JSON"
  TBLPROPERTIES (
    "quality" = "bronze",
    "pipelines.reset.allowed" = false
  )
AS
SELECT
  *,
  current_timestamp() AS processing_time,
  _metadata.file_name AS source_file
FROM STREAM read_files(
  "${source}/orders",
  format => 'json'
);

-------------------------------------------------------
-- CAMADA SILVER: Limpar e transformar
-------------------------------------------------------
-- Analisar timestamp e selecionar colunas relevantes
-- Cria uma streaming table limpa e validada
-------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE silver.orders_clean
  (
    CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL),
    CONSTRAINT valid_timestamp EXPECT (order_timestamp > "2020-01-01")
  )
  COMMENT "Dados de pedidos limpos com campos validados"
  TBLPROPERTIES ("quality" = "silver")
AS
SELECT
  order_id,
  timestamp(order_timestamp) AS order_timestamp,
  customer_id,
  notifications
FROM STREAM bronze.orders;

-------------------------------------------------------
-- CAMADA GOLD: Agregação de negócio
-------------------------------------------------------
-- Criar uma materialized view para resumo diário de pedidos
-- Materialized views otimizam o refresh automaticamente
-------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW gold.order_summary
  COMMENT "Contagens diárias de pedidos agregadas da camada silver"
  TBLPROPERTIES ("quality" = "gold")
AS
SELECT
  date(order_timestamp) AS order_date,
  count(*) AS total_daily_orders,
  count(DISTINCT customer_id) AS unique_customers
FROM silver.orders_clean
GROUP BY date(order_timestamp);

-------------------------------------------------------
-- NOTAS:
-- 1. Este ficheiro funciona sozinho ou como parte de um pipeline maior
-- 2. As tabelas deste ficheiro podem ser referenciadas por outros ficheiros
-- 3. Substituição de variável: ${source} é substituído em runtime
-- 4. Streaming tables usam checkpoints para processamento incremental
-- 5. Materialized views tratam full refreshes de forma eficiente
-------------------------------------------------------
