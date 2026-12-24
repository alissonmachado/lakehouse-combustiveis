"""Regras do projeto, separadas dos notebooks para poderem ser testadas."""
import codecs
import re
import unicodedata

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LIMITE_REJEICAO = 0.01
OBRIGATORIAS = [
    "regiao_sigla", "estado_sigla", "municipio", "revenda", "cnpj_da_revenda",
    "produto", "data_da_coleta", "valor_de_venda", "unidade_de_medida", "bandeira",
]
UFS = ("AC AL AM AP BA CE DF ES GO MA MG MS MT PA PB PE PI PR "
       "RJ RN RO RR RS SC SE SP TO").split()

DATA_SQL = """
    try_cast(CASE WHEN trim(data_da_coleta) RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}$'
        THEN concat(right(trim(data_da_coleta), 4), '-',
                    substr(trim(data_da_coleta), 4, 2), '-',
                    left(trim(data_da_coleta), 2))
    END AS DATE) AS data_coleta
"""


def normalizar(nome: str) -> str:
    texto = unicodedata.normalize("NFKD", nome).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", texto.lower()).strip("_")


def codificacao(caminho: str) -> str:
    with open(caminho, "rb") as arquivo:
        amostra = arquivo.read(1_000_000)
    try:
        codecs.getincrementaldecoder("utf-8")().decode(amostra)
        return "UTF-8"
    except UnicodeDecodeError:
        return "ISO-8859-1"


def validar_semestre(semestre: str) -> str:
    if not re.fullmatch(r"\d{4}-0[12]", semestre):
        raise ValueError("Use o formato AAAA-01 ou AAAA-02")
    return semestre


def validar_colunas(colunas: list) -> None:
    faltando = sorted(set(OBRIGATORIAS) - set(colunas))
    if faltando:
        raise ValueError(f"Colunas ausentes: {faltando}. Recebidas: {colunas}")


def limpar(bronze: DataFrame) -> DataFrame:
    return bronze.selectExpr(
        "semestre",
        DATA_SQL,
        "regexp_replace(upper(cnpj_da_revenda), '[^0-9A-Z]', '') AS cnpj",
        "trim(revenda) AS revenda",
        "upper(trim(municipio)) AS municipio",
        "upper(trim(estado_sigla)) AS uf",
        "upper(trim(regiao_sigla)) AS regiao",
        "upper(trim(produto)) AS produto",
        "upper(trim(bandeira)) AS bandeira",
        "trim(unidade_de_medida) AS unidade",
        "try_cast(replace(trim(valor_de_venda), ',', '.') AS DECIMAL(10,3)) AS preco",
        "data_da_coleta AS data_original",
        "valor_de_venda AS preco_original",
    )


def marcar_motivos(df: DataFrame) -> DataFrame:
    """Aplica as regras Q1 a Q5; motivo vazio significa linha válida."""
    def regra(condicao, texto):
        return F.when(F.coalesce(condicao, F.lit(True)), texto)

    return df.withColumn("motivo", F.concat_ws(
        "; ",
        regra(F.col("data_coleta").isNull(), "Q1 data inválida"),
        regra(F.col("preco") <= 0, "Q2 preço inválido"),
        regra(F.length("cnpj") != 14, "Q3 CNPJ inválido"),
        regra(F.col("produto") == "", "Q4 produto vazio"),
        regra(~F.col("uf").isin(UFS), "Q5 UF inválida"),
    ))


def gravar_semestre(spark, df: DataFrame, tabela: str, semestre: str) -> None:
    """Troca somente os dados do semestre informado."""
    df.createOrReplaceTempView("novos_dados")
    if not spark.catalog.tableExists(tabela):
        spark.sql(f"CREATE TABLE {tabela} USING ICEBERG AS SELECT * FROM novos_dados")
        return
    spark.sql(f"DELETE FROM {tabela} WHERE semestre = :s", args={"s": semestre})
    spark.sql(f"INSERT INTO {tabela} BY NAME SELECT * FROM novos_dados")

def validar_rejeicao(total: int, rejeitados: int) -> None:
    if not total:
        raise ValueError("Sem registros na bronze para o semestre")
    if rejeitados / total > LIMITE_REJEICAO:
        raise ValueError(f"Q6: {rejeitados} de {total} linhas rejeitadas")


def deduplicar(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["cnpj", "produto", "data_coleta", "preco", "unidade"])


def modelo_gold(silver: DataFrame) -> dict:
    from pyspark.sql import Window

    precos = deduplicar(silver)
    cadastro = Window.partitionBy("cnpj").orderBy(
        F.desc("data_coleta"), "revenda", "municipio", "uf", "regiao", "bandeira"
    )
    dim = (precos.withColumn("ordem", F.row_number().over(cadastro))
           .where("ordem = 1")
           .select("cnpj", "revenda", "municipio", "uf", "regiao", "bandeira"))
    fato = precos.select("cnpj", "data_coleta", "uf", "produto", "unidade", "preco")
    mensal = (fato.groupBy(F.trunc("data_coleta", "month").alias("mes"),
                           "uf", "produto", "unidade")
              .agg(F.avg("preco").alias("preco_medio"), F.count("*").alias("amostras"))
              .withColumn("amostra_suficiente", F.col("amostras") >= 30))
    return {"dim_revenda": dim, "fato_preco": fato, "preco_mensal_uf": mensal}
