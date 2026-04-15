-------------------------------------------------------
-- CUSTOMERS PIPELINE WITH AUTO CDC
-- Lakeflow Spark Declarative Pipelines
-------------------------------------------------------
-- Este ficheiro demonstra Change Data Capture (CDC)
-- usando a funcionalidade AUTO CDC INTO para SCD Type 1
--
-- O AUTO CDC trata automaticamente:
-- - Operações INSERT (novos clientes)
-- - Operações UPDATE (alterações de clientes)
-- - Operações DELETE (remoção de clientes)
-------------------------------------------------------

-------------------------------------------------------
-- CAMADA BRONZE: Ingerir dados CDC brutos
-------------------------------------------------------
-- Ingerir eventos CDC do sistema de origem
-- Cada registo contém: campos de dados + tipo de operação
-------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE bronze.customers_raw
  COMMENT "Eventos CDC brutos para dados de clientes"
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
  "${source}/customers",
  format => 'json'
);

-------------------------------------------------------
-- CAMADA BRONZE: Limpar e validar dados CDC
-------------------------------------------------------
-- Adicionar verificações de qualidade antes de aplicar CDC
-- Transformar campo timestamp para sequenciação correta
-------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE bronze.customers_clean
  (
    -- Validações críticas — falhar o update se violadas
    CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    CONSTRAINT valid_operation EXPECT (operation IS NOT NULL) ON VIOLATION DROP ROW,

    -- Validações de regras de negócio — qualidade dependente da operação
    CONSTRAINT valid_name EXPECT (name IS NOT NULL OR operation = 'DELETE'),
    CONSTRAINT valid_address EXPECT (
      (address IS NOT NULL AND
       city IS NOT NULL AND
       state IS NOT NULL AND
       zip_code IS NOT NULL) OR
      operation = 'DELETE'
    ),

    -- Validação de formato de email — descartar linhas inválidas
    CONSTRAINT valid_email EXPECT (
      rlike(email, '^([a-zA-Z0-9_\\-\\.]+)@([a-zA-Z0-9_\\-\\.]+)\\.([a-zA-Z]{2,5})$') OR
      operation = 'DELETE'
    ) ON VIOLATION DROP ROW
  )
  COMMENT "Eventos CDC validados prontos para processamento"
  TBLPROPERTIES ("quality" = "bronze")
AS
SELECT
  *,
  -- Converter Unix timestamp para timestamp para sequenciação
  CAST(from_unixtime(timestamp) AS timestamp) AS timestamp_datetime
FROM STREAM bronze.customers_raw;

-------------------------------------------------------
-- CAMADA SILVER: Aplicar CDC com AUTO CDC INTO
-------------------------------------------------------
-- Criar a tabela de destino para SCD Type 1
-- Será atualizada automaticamente pelo flow CDC
-------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE silver.customers
  COMMENT "Estado atual dos clientes (SCD Type 1)";

-------------------------------------------------------
-- CREATE FLOW: Processamento Auto CDC
-------------------------------------------------------
-- O flow processa automaticamente as operações CDC:
-- - INSERT: Adiciona novos clientes
-- - UPDATE: Modifica clientes existentes (sobrescreve)
-- - DELETE: Remove clientes da tabela de destino
-------------------------------------------------------

CREATE FLOW customers_cdc_flow AS
AUTO CDC INTO silver.customers
FROM STREAM bronze.customers_clean
  KEYS (customer_id)
  APPLY AS DELETE WHEN operation = 'DELETE'
  SEQUENCE BY timestamp_datetime
  COLUMNS * EXCEPT (timestamp, _rescued_data, operation, processing_time, source_file)
  STORED AS SCD TYPE 1;


-------------------------------------------------------
-- CAMADA GOLD: Análise de clientes
-------------------------------------------------------
-- Criar vistas de negócio a partir do estado atual dos clientes
-------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW gold.customer_summary
  COMMENT "Resumo de clientes com métricas derivadas"
  TBLPROPERTIES ("quality" = "gold")
AS
SELECT
  customer_id,
  name,
  state,
  city,
  current_timestamp() AS last_refreshed
FROM silver.customers;
