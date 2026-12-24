# Databricks notebook source
import shutil
import tempfile
import zipfile
from pathlib import Path

import requests
from pyspark.sql import functions as F

from lakehouse import (OBRIGATORIAS, codificacao, gravar_semestre, normalizar,
                       validar_colunas, validar_semestre)

dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("semestre", "2026-01")
catalogo = dbutils.widgets.get("catalogo")
semestre = validar_semestre(dbutils.widgets.get("semestre"))
schema = f"{catalogo}.combustiveis_bronze"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {schema}.landing")

# COMMAND ----------
landing = Path(f"/Volumes/{catalogo}/combustiveis_bronze/landing")
pacote = landing / f"ca-{semestre}.zip"
url = ("https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/"
       f"arquivos/shpc/dsas/ca/{pacote.name}")

if not pacote.exists():
    with tempfile.TemporaryDirectory() as pasta:
        temporario = Path(pasta) / pacote.name
        try:
            with requests.get(url, stream=True, timeout=60) as resposta:
                resposta.raise_for_status()
                with open(temporario, "wb") as arquivo:
                    for bloco in resposta.iter_content(1 << 20):
                        arquivo.write(bloco)
        except requests.RequestException as erro:
            raise RuntimeError(f"Baixe {url} e envie para {landing}") from erro
        if not zipfile.is_zipfile(temporario):
            raise RuntimeError(f"A resposta não é um ZIP. Envie o arquivo para {landing}")
        shutil.copyfile(temporario, pacote)

# COMMAND ----------
destino = landing / f"ca-{semestre}"
destino.mkdir(exist_ok=True)
arquivos = []
with zipfile.ZipFile(pacote) as conteudo:
    for nome in conteudo.namelist():
        if nome.lower().endswith(".csv"):
            saida = destino / Path(nome).name
            with conteudo.open(nome) as origem, open(saida, "wb") as arquivo:
                shutil.copyfileobj(origem, arquivo)
            arquivos.append(str(saida))
    if not arquivos:
        raise ValueError(f"Nenhum CSV no pacote: {conteudo.namelist()}")

# COMMAND ----------
bruto = (spark.read.option("header", True).option("sep", ";")
         .option("encoding", codificacao(arquivos[0])).csv(arquivos)
         .select("*", F.col("_metadata.file_name").alias("arquivo")))
bruto = bruto.toDF(*[normalizar(c) for c in bruto.columns])
validar_colunas(bruto.columns)
bruto = bruto.select(*OBRIGATORIAS, "arquivo", F.lit(semestre).alias("semestre"),
                     F.current_timestamp().alias("carregado_em"))
gravar_semestre(spark, bruto, f"{schema}.precos", semestre)
display(spark.table(f"{schema}.precos").groupBy("semestre", "arquivo").count())