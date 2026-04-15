# Workshop Data Engineering - Ipiranga

Workshop pratico de Data Engineering na plataforma Databricks.

## Pre-requisitos

- Uma conta Databricks Free Edition (crie em [databricks.com/try-databricks](https://www.databricks.com/try-databricks))

## Como comecar

1. Acesse o seu workspace Databricks Free Edition
2. Importe esta pasta para o seu workspace
2. Execute o notebook `setup/setup.py` **uma unica vez** no inicio do workshop
3. Guarde os valores exibidos no final do setup (catalogo, schema e caminho do volume)
4. Siga os exercicios em ordem, do 1 ao 4

## Exercicios

| # | Tema | Duracao |
|---|------|---------|
| 1 | Delta Lake e Governanca de Dados | ~40 min |
| 2 | ELT com Spark SQL e Python | ~50 min |
| 3 | Lakeflow Spark Declarative Pipelines | ~50 min |
| 4 | Change Data Capture e Producao | ~45 min |

Cada exercicio contem instrucoes detalhadas e celulas com `TODO` para completar.

## Limpeza

No final do workshop, execute a celula de limpeza no exercicio 4 para remover o catalogo e todos os recursos criados.
