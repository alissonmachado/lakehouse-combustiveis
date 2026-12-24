from pathlib import Path

import pytest
import yaml
from pyspark.sql import SparkSession

from src import lakehouse as lh


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


def test_bundle():
    root = Path(__file__).resolve().parents[1]
    config = yaml.safe_load((root / "databricks.yml").read_text())
    tasks = config["resources"]["jobs"]["combustiveis"]["tasks"]
    assert [t["task_key"] for t in tasks] == ["bronze", "silver", "gold"]
    for task in tasks:
        path = root / task["notebook_task"]["notebook_path"]
        assert path.read_text(encoding="utf8").startswith("# Databricks notebook source")


def test_contrato():
    assert lh.validar_semestre("2026-02") == "2026-02"
    with pytest.raises(ValueError):
        lh.validar_semestre("2026-03")
    with pytest.raises(ValueError, match="produto"):
        lh.validar_colunas(set(lh.OBRIGATORIAS) - {"produto"})
    lh.validar_rejeicao(100, 1)
    with pytest.raises(ValueError, match="Q6"):
        lh.validar_rejeicao(99, 1)
    with pytest.raises(ValueError):
        lh.validar_rejeicao(0, 0)


def test_limpeza(spark):
    bronze = spark.sql("""
        SELECT * FROM VALUES
        ('se','sp','Itu','Posto','AB.345.678/0001-90',' gasolina ','29/02/2024','5,29','L','x'),
        ('se','XX','Itu','Posto',NULL,' ','31/02/2024','abc','L','x')
        AS t(regiao_sigla, estado_sigla, municipio, revenda, cnpj_da_revenda,
             produto, data_da_coleta, valor_de_venda, unidade_de_medida, bandeira)
    """).selectExpr("*", "'2024-01' as semestre")
    boa, ruim = lh.marcar_motivos(lh.limpar(bronze)).orderBy("motivo").collect()
    assert boa.motivo == "" and boa.produto == "GASOLINA"
    assert boa.cnpj == "AB345678000190" and str(boa.preco) == "5.290"
    assert str(boa.data_coleta) == "2024-02-29"
    assert all(f"Q{i}" in ruim.motivo for i in range(1, 6))


def test_gold(spark):
    dados = spark.sql("""
        SELECT '1' cnpj, 'SP' uf, 'SE' regiao, 'ITU' municipio, 'X' bandeira,
               'GASOLINA' produto, * FROM VALUES
        ('A', DATE '2025-01-01', 4, 'L'),
        ('A', DATE '2025-01-01', 4, 'L'),
        ('B', DATE '2025-01-02', 6, 'L'),
        ('B', DATE '2025-01-02', 6, 'kg')
        AS t(revenda, data_coleta, preco, unidade)
    """)
    gold = lh.modelo_gold(dados)
    assert gold["dim_revenda"].first().revenda == "B"
    litro, kg = gold["preco_mensal_uf"].orderBy("unidade").collect()
    assert litro.amostras == 2 and litro.preco_medio == 5
    assert not litro.amostra_suficiente and kg.amostras == 1
