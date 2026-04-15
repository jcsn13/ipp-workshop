# Databricks notebook source
# MAGIC %md
# MAGIC # Configuração do Workshop — Data Engineering Ipiranga
# MAGIC
# MAGIC Este notebook configura o ambiente para o workshop de 4 horas sobre Delta Lake, ELT com Spark, Lakeflow Pipelines e Governança de Dados.
# MAGIC
# MAGIC **Execute este notebook UMA VEZ no início do workshop.**
# MAGIC
# MAGIC ## O que esta configuração cria:
# MAGIC
# MAGIC 1. **Catálogo** — Catálogo por utilizador (`ipiranga_workshop_<username>`)
# MAGIC 2. **Schemas** — default, bronze, silver, gold e governance
# MAGIC 3. **Volume Raw** — Um Volume UC para receber ficheiros de dados brutos
# MAGIC 4. **Tabelas Delta** — Tabelas pré-populadas para os exercícios 1 e 2
# MAGIC 5. **Dados de exemplo** — Ficheiros JSON para os exercícios 3 e 4

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 1: Inicializar o ambiente do workshop

# COMMAND ----------

import re

# Obter informação do utilizador atual
current_user = spark.sql("SELECT current_user()").collect()[0][0]
username = current_user.split("@")[0]

# Limpar username para uso em nomes (remover caracteres especiais)
clean_username = re.sub(r'[^a-z0-9]', '_', username.lower())

# Classe auxiliar para o workshop
class WorkshopHelper:
    def __init__(self):
        self.username = username
        self.clean_username = clean_username
        self.catalog_name = f"ipiranga_workshop_{clean_username}"
        self.default_schema = "default"

        # Caminhos
        self.working_dir = f"/Volumes/{self.catalog_name}/{self.default_schema}/raw"

        # Nomes dos schemas
        self.bronze_schema = "bronze"
        self.silver_schema = "silver"
        self.gold_schema = "gold"
        self.governance_schema = "governance"

    def print_config(self):
        print(f"""
Configuração do Workshop
=======================
Utilizador: {self.username}
Catálogo: {self.catalog_name}
Diretório de trabalho: {self.working_dir}

Schemas:
- Default: {self.catalog_name}.{self.default_schema}
- Bronze: {self.catalog_name}.{self.bronze_schema}
- Silver: {self.catalog_name}.{self.silver_schema}
- Gold: {self.catalog_name}.{self.gold_schema}
- Governance: {self.catalog_name}.{self.governance_schema}
        """)

# Inicializar o helper
DA = WorkshopHelper()
DA.print_config()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 2: Limpar recursos de workshops anteriores (se existirem)

# COMMAND ----------

# Remover catálogo existente (cascata para todos os schemas, tabelas, volumes)
try:
    spark.sql(f"DROP CATALOG IF EXISTS {DA.catalog_name} CASCADE")
    print(f"Catálogo existente removido: {DA.catalog_name}")
except Exception as e:
    print(f"Nota: Não havia catálogo anterior para remover (normal na primeira execução)")

print(f"\nA iniciar configuração nova para: {DA.catalog_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 3: Criar catálogo e schemas

# COMMAND ----------

# Criar o catálogo
spark.sql(f"CREATE CATALOG IF NOT EXISTS {DA.catalog_name}")
print(f"Catálogo criado: {DA.catalog_name}")

# Criar o schema default para volumes
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DA.catalog_name}.{DA.default_schema}")
print(f"Schema criado: {DA.catalog_name}.{DA.default_schema}")

# Criar os schemas da arquitetura medallion + governance
schemas_to_create = [DA.bronze_schema, DA.silver_schema, DA.gold_schema, DA.governance_schema]

for schema in schemas_to_create:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DA.catalog_name}.{schema}")
    print(f"Schema criado: {DA.catalog_name}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 4: Criar volume raw para dados de origem

# COMMAND ----------

# Criar volume no schema default para ficheiros de dados brutos
volume_name = "raw"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {DA.catalog_name}.{DA.default_schema}.{volume_name}")
print(f"Volume criado: {DA.catalog_name}.{DA.default_schema}.{volume_name}")
print(f"  Caminho: {DA.working_dir}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 5: Criar diretórios para dados de origem

# COMMAND ----------

# Criar diretórios para dados de origem
dbutils.fs.mkdirs(f"{DA.working_dir}/orders")
dbutils.fs.mkdirs(f"{DA.working_dir}/status")
dbutils.fs.mkdirs(f"{DA.working_dir}/customers")

print("Diretórios de dados de origem criados:")
print(f"  - {DA.working_dir}/orders")
print(f"  - {DA.working_dir}/status")
print(f"  - {DA.working_dir}/customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 6: Gerar dados de exemplo de pedidos

# COMMAND ----------

import json
from datetime import datetime, timedelta
import random

# Gerar pedidos de exemplo
def generate_orders(num_orders=174, file_name="00.json"):
    """Gera dados de exemplo de pedidos"""
    orders = []
    base_date = datetime(2024, 1, 1)

    for i in range(num_orders):
        order = {
            "order_id": f"ORD{i+1000:05d}",
            "order_timestamp": (base_date + timedelta(days=random.randint(0, 30))).isoformat(),
            "customer_id": f"CUST{random.randint(1, 100):04d}",
            "notifications": {
                "email": random.choice([True, False]),
                "sms": random.choice([True, False])
            }
        }
        orders.append(order)

    # Escrever no volume
    file_path = f"{DA.working_dir}/orders/{file_name}"
    dbutils.fs.put(file_path, "\n".join([json.dumps(order) for order in orders]), overwrite=True)

    return len(orders)

# Gerar ficheiro inicial de pedidos
num_orders = generate_orders(num_orders=174, file_name="00.json")
print(f"Geradas {num_orders} pedidos de exemplo em 00.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 7: Gerar dados de exemplo de estado

# COMMAND ----------

def generate_status_updates(num_updates=536, file_name="00.json"):
    """Gera atualizações de estado de pedidos de exemplo"""
    statuses = ['realizado', 'em preparação', 'a caminho', 'entregue', 'cancelado']
    status_updates = []

    base_timestamp = datetime(2024, 1, 1).timestamp()

    for i in range(num_updates):
        update = {
            "order_id": f"ORD{random.randint(1000, 1173):05d}",
            "order_status": random.choice(statuses),
            "status_timestamp": base_timestamp + (i * 3600)  # Unix timestamp
        }
        status_updates.append(update)

    # Escrever no volume
    file_path = f"{DA.working_dir}/status/{file_name}"
    dbutils.fs.put(file_path, "\n".join([json.dumps(update) for update in status_updates]), overwrite=True)

    return len(status_updates)

# Gerar ficheiro inicial de estado
num_status = generate_status_updates(num_updates=536, file_name="00.json")
print(f"Geradas {num_status} atualizações de estado de exemplo em 00.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 8: Gerar dados de exemplo de CDC de clientes

# COMMAND ----------

def generate_customer_cdc(file_name="00.json"):
    """Gera eventos CDC de clientes de exemplo"""
    customers = []
    base_timestamp = datetime(2024, 1, 1).timestamp()

    nomes_br = [
        "Ana Silva", "Bruno Santos", "Carla Oliveira", "Diego Souza",
        "Elena Ferreira", "Felipe Costa", "Gabriela Lima", "Henrique Pereira",
        "Isabela Rodrigues", "João Almeida", "Karina Nascimento", "Lucas Barbosa",
        "Mariana Ribeiro", "Nicolas Carvalho", "Patrícia Gomes", "Rafael Martins",
        "Sofia Araújo", "Thiago Monteiro", "Valentina Correia", "William Teixeira"
    ]

    cidades_estados = [
        ("São Paulo", "SP", "01000"), ("Rio de Janeiro", "RJ", "20000"),
        ("Belo Horizonte", "MG", "30000"), ("Salvador", "BA", "40000"),
        ("Curitiba", "PR", "80000"), ("Porto Alegre", "RS", "90000"),
        ("Recife", "PE", "50000"), ("Fortaleza", "CE", "60000"),
        ("Brasília", "DF", "70000"), ("Manaus", "AM", "69000"),
        ("Goiânia", "GO", "74000"), ("Campinas", "SP", "13000"),
        ("Florianópolis", "SC", "88000"), ("Belém", "PA", "66000"),
    ]

    logradouros = [
        "Rua das Flores", "Av. Paulista", "Rua XV de Novembro",
        "Av. Brasil", "Rua Sete de Setembro", "Av. Atlântica",
        "Rua Augusta", "Av. Beira Mar", "Rua da Consolação",
        "Av. Ipiranga", "Rua Oscar Freire", "Av. Getúlio Vargas",
        "Rua Tiradentes", "Av. Rio Branco", "Rua Padre Eustáquio",
        "Rua Santos Dumont", "Av. Presidente Vargas", "Rua Dom Pedro II",
        "Av. Amazonas", "Rua Bahia"
    ]

    # Operações INSERT — 20 novos clientes
    for i in range(1, 21):
        cidade, estado, cep_base = random.choice(cidades_estados)
        customer = {
            "customer_id": f"CUST{i:04d}",
            "name": nomes_br[i - 1],
            "email": f"cliente{i}@exemplo.com.br",
            "address": f"{logradouros[i - 1]}, {random.randint(1, 3000)}",
            "city": cidade,
            "state": estado,
            "zip_code": f"{cep_base}-{random.randint(100, 999):03d}",
            "operation": "INSERT",
            "timestamp": base_timestamp + (i * 1000)
        }
        customers.append(customer)

    # Operações UPDATE — 5 clientes mudam email/morada
    cidades_update = [
        ("Campinas", "SP", "13015"), ("Niterói", "RJ", "24020"),
        ("Uberlândia", "MG", "38400"), ("Santos", "SP", "11010"),
        ("Joinville", "SC", "89201"),
    ]
    for idx, i in enumerate([1, 5, 10, 15, 20]):
        cidade_u, estado_u, cep_u = cidades_update[idx]
        customer = {
            "customer_id": f"CUST{i:04d}",
            "name": nomes_br[i - 1],
            "email": f"novoemail{i}@exemplo.com.br",
            "address": f"Av. da Liberdade, {random.randint(1, 2000)}",
            "city": cidade_u,
            "state": estado_u,
            "zip_code": f"{cep_u}-{random.randint(100, 999):03d}",
            "operation": "UPDATE",
            "timestamp": base_timestamp + (30 * 1000) + (i * 100)
        }
        customers.append(customer)

    # Operações DELETE — 2 clientes removidos
    for i in [3, 7]:
        customer = {
            "customer_id": f"CUST{i:04d}",
            "operation": "DELETE",
            "timestamp": base_timestamp + (60 * 1000) + (i * 100)
        }
        customers.append(customer)

    # Escrever no volume
    file_path = f"{DA.working_dir}/customers/{file_name}"
    dbutils.fs.put(file_path, "\n".join([json.dumps(c) for c in customers]), overwrite=True)

    return len(customers)

# Gerar ficheiro inicial de CDC de clientes
num_customers = generate_customer_cdc(file_name="00.json")
print(f"Gerados {num_customers} eventos CDC de clientes em 00.json")
print(f"  - 20 operações INSERT")
print(f"  - 5 operações UPDATE")
print(f"  - 2 operações DELETE")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 9: Criar tabelas Delta pré-populadas
# MAGIC
# MAGIC Estas tabelas ficam disponíveis imediatamente para os exercícios 1 e 2, sem necessidade de executar o pipeline.

# COMMAND ----------

# Definir catálogo ativo
spark.sql(f"USE CATALOG {DA.catalog_name}")
spark.sql(f"USE SCHEMA {DA.default_schema}")

# --- Tabela de pedidos (para exercício 1 - Delta Lake) ---
from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product", StringType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
])

orders_data = [
    Row("ORD-001", "CUST-A", "Laptop",    1200.00, "completed"),
    Row("ORD-002", "CUST-B", "Phone",      800.00, "completed"),
    Row("ORD-003", "CUST-A", "Tablet",     450.00, "pending"),
    Row("ORD-004", "CUST-C", "Headphones", 150.00, "completed"),
    Row("ORD-005", "CUST-B", "Monitor",    600.00, "cancelled"),
]

orders_df = spark.createDataFrame(orders_data, orders_schema)
orders_df.write.format("delta").mode("overwrite").saveAsTable("orders_lab")
print("Tabela criada: default.orders_lab (5 pedidos)")

# COMMAND ----------

# --- Tabela de pedidos do volume (174 pedidos para exercício 2 - Spark ELT) ---
orders_volume_path = f"{DA.working_dir}/orders/00.json"
orders_volume_df = spark.read.json(orders_volume_path)
orders_volume_df.write.format("delta").mode("overwrite").saveAsTable("orders_volume")
print(f"Tabela criada: default.orders_volume ({orders_volume_df.count()} pedidos)")

# COMMAND ----------

# --- Tabela de atualizações de estado (para exercício 2 - Spark ELT) ---
status_json_path = f"{DA.working_dir}/status/00.json"
status_df = spark.read.json(status_json_path)
status_df.write.format("delta").mode("overwrite").saveAsTable("status_updates")
print(f"Tabela criada: default.status_updates ({status_df.count()} registos)")

# COMMAND ----------

# --- Tabela de clientes CDC (para exercício 2 - Spark ELT) ---
customers_json_path = f"{DA.working_dir}/customers/00.json"
customers_df = spark.read.json(customers_json_path)
customers_df.write.format("delta").mode("overwrite").saveAsTable("customers_raw")
print(f"Tabela criada: default.customers_raw ({customers_df.count()} registos)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 10: Configuração concluída!

# COMMAND ----------

catalog = DA.catalog_name
working_dir = DA.working_dir

print(f"""
================================================================================
                    CONFIGURAÇÃO DO WORKSHOP CONCLUÍDA!
================================================================================

IMPORTANTE: Guarde estes valores para as definições do seu pipeline:

1. Catálogo predefinido: {catalog}
2. Schema predefinido: bronze
3. Variável de configuração:
     Chave: source
     Valor: {working_dir}

Zona de receção de dados brutos:
  {working_dir}

Schemas criados:
  - {catalog}.default
  - {catalog}.bronze
  - {catalog}.silver
  - {catalog}.gold
  - {catalog}.governance

Tabelas pré-populadas:
  - {catalog}.default.orders_lab (5 pedidos para exercício 1)
  - {catalog}.default.orders_volume (174 pedidos para exercício 2)
  - {catalog}.default.status_updates (536 atualizações de estado)
  - {catalog}.default.customers_raw (27 eventos CDC)

Dados brutos de exemplo criados:
  - 174 pedidos em orders/00.json
  - 536 atualizações de estado em status/00.json
  - 27 eventos CDC de clientes em customers/00.json

--------------------------------------------------------------------------------
Próximos passos:
  1. Abra "exercise_1/exercise_1.py"
  2. Comece o exercício de Delta Lake + Governança de Dados
================================================================================
""")
