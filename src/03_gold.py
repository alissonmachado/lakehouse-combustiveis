# Databricks notebook source
from lakehouse import modelo_gold

dbutils.widgets.text("catalogo", "workspace")
catalogo = dbutils.widgets.get("catalogo")
schema = f"{catalogo}.combustiveis_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
silver = spark.table(f"{catalogo}.combustiveis_silver.precos")
for nome, dados in modelo_gold(silver).items():
    dados.createOrReplaceTempView("resultado_gold")
    spark.sql(f"CREATE OR REPLACE TABLE {schema}.{nome} USING ICEBERG "
              "AS SELECT * FROM resultado_gold")
