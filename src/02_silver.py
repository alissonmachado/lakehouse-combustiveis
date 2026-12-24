# Databricks notebook source
from lakehouse import (deduplicar, gravar_semestre, limpar, marcar_motivos,
                       validar_rejeicao, validar_semestre)
from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("semestre", "2026-01")
catalogo = dbutils.widgets.get("catalogo")
semestre = validar_semestre(dbutils.widgets.get("semestre"))
schema = f"{catalogo}.combustiveis_silver"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

bronze = spark.table(f"{catalogo}.combustiveis_bronze.precos").where(
    F.col("semestre") == semestre
)
dados = marcar_motivos(limpar(bronze))
invalidos = F.col("motivo") != ""
total, rejeitados = dados.agg(
    F.count("*"), F.count(F.when(invalidos, 1))
).first()

gravar_semestre(spark, dados.where(invalidos), f"{schema}.precos_rejeitados", semestre)
validar_rejeicao(total, rejeitados)
validos = dados.where(~invalidos).drop("motivo", "data_original", "preco_original")
gravar_semestre(spark, deduplicar(validos), f"{schema}.precos", semestre)
