# Databricks notebook source
# MAGIC %md
# MAGIC # desafio2_provas · as evidências do formulário
# MAGIC
# MAGIC **Lakehouse Sísmico · desafio 2 · rode depois do `desafio2_bronze_fontes` (EMSC carregado duas vezes)**
# MAGIC
# MAGIC | Seção | Vai para o campo do formulário |
# MAGIC |---|---|
# MAGIC | 1 · Contagens lado a lado | Prova 1 — contagens |
# MAGIC | 2 · Por magnitude | Prova 1 (o "por que não batem") |
# MAGIC | 3 · Histórico do `emsc_raw` | Prova 2 — DESCRIBE HISTORY |
# MAGIC | 4 · Laboratório (opcional) | A armadilha do checkpoint |
# MAGIC
# MAGIC As células que imprimem texto já saem no formato de colar no formulário (os campos de prova são texto puro).

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "sismos")
dbutils.widgets.dropdown("laboratorio", "nao", ["nao", "sim"])
CATALOGO = dbutils.widgets.get("catalogo")
LAB      = dbutils.widgets.get("laboratorio") == "sim"

USGS = f"{CATALOGO}.bronze.terremotos_raw"
EMSC = f"{CATALOGO}.bronze.emsc_raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Eventos por mês, lado a lado
# MAGIC O mês sai do nome do arquivo (`mes=07`), que é a janela pedida à API. As duas Bronzes têm o mesmo grão
# MAGIC (1 linha = 1 resposta mensal), então dá para comparar sem explodir nada: `size(features)` já é o número de eventos.

# COMMAND ----------

def por_mes(tabela, nome):
    return (spark.table(tabela)
            .groupBy(F.regexp_extract("_source_file", r"mes=([0-9]+)", 1).alias("mes"))
            .agg(F.sum(F.size("features")).alias(nome)))

lado_a_lado = (por_mes(USGS, "usgs").join(por_mes(EMSC, "emsc"), "mes", "full")
               .withColumn("emsc_por_usgs", F.round(F.col("emsc") / F.col("usgs"), 2))
               .orderBy("mes"))
display(lado_a_lado)

def fmt(n):
    """2258 -> '2.258' (milhar com ponto, como no Brasil)"""
    return f"{int(n):,}".replace(",", ".")

pdf = lado_a_lado.toPandas()
total = pdf[["usgs", "emsc"]].sum()
print(f"{'mês':<4} {'usgs':>7} {'emsc':>7} {'emsc/usgs':>10}")
for _, r in pdf.iterrows():
    print(f"{r.mes:<4} {fmt(r.usgs):>7} {fmt(r.emsc):>7} {r.emsc_por_usgs:>10}")
print(f"{'tot':<4} {fmt(total.usgs):>7} {fmt(total.emsc):>7} {round(total.emsc / total.usgs, 2):>10}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · A mesma comparação, por faixa de magnitude
# MAGIC Se o EMSC tivesse "mais terremotos de verdade", a diferença apareceria em todas as faixas. Não é o que acontece.
# MAGIC Aqui, sim, é preciso `explode`: a magnitude está dentro de cada evento. Nas duas fontes o campo se chama `properties.mag`.

# COMMAND ----------

def por_faixa(tabela, nome):
    return (spark.table(tabela)
            .select(F.explode("features").alias("f"))
            .select(F.when(F.col("f.properties.mag") >= 5, "5 ou mais")
                     .when(F.col("f.properties.mag") >= 4, "4 a 4,9")
                     .when(F.col("f.properties.mag") >= 3, "3 a 3,9")
                     .otherwise("2,5 a 2,9").alias("faixa"))
            .groupBy("faixa").agg(F.count("*").alias(nome)))

faixas = (por_faixa(USGS, "usgs").join(por_faixa(EMSC, "emsc"), "faixa", "full")
          .withColumn("emsc_por_usgs", F.round(F.col("emsc") / F.col("usgs"), 2))
          .orderBy("faixa"))
display(faixas)

for _, r in faixas.toPandas().iterrows():
    print(f"{r.faixa:<10} usgs {fmt(r.usgs):>7}  emsc {fmt(r.emsc):>7}  emsc/usgs {r.emsc_por_usgs}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Como ler:** nas magnitudes baixas o EMSC tem várias vezes mais eventos; em 5 ou mais, as duas ficam perto de 1 para 1.
# MAGIC Terremoto grande, todo mundo registra. Terremoto pequeno só é registrado onde há sismógrafo perto, e o EMSC agrega
# MAGIC redes regionais (Europa, Mediterrâneo, Indonésia, Chile...) que o USGS não cataloga fora dos EUA.
# MAGIC Nenhuma das duas está "errada": são **catálogos** diferentes, com cobertura diferente. Por isso, nas próximas
# MAGIC camadas, as fontes nunca são somadas: o mesmo terremoto grande está nas duas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · `DESCRIBE HISTORY` do `emsc_raw`
# MAGIC Esperado: versão 0 = `CREATE TABLE`, uma ou mais `STREAMING UPDATE` que somam 12 linhas, e **nenhuma versão nova**
# MAGIC depois da segunda execução (o `_ingested_at` mais recente continua sendo o da primeira carga).

# COMMAND ----------

hist = (spark.sql(f"DESCRIBE HISTORY {EMSC}")
        .select("version", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").alias("timestamp"), "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas"))
        .orderBy("version"))
display(hist)

for r in hist.collect():
    print(f"v{r.version:<3} {r.timestamp}  {r.operation:<17} linhas={r.linhas_gravadas}")

ultima_carga = spark.table(EMSC).agg(F.max("_ingested_at")).first()[0]
print(f"\nlinhas na tabela: {spark.table(EMSC).count()}   última carga (_ingested_at): {ultima_carga}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Laboratório (opcional): duas fontes, um checkpoint
# MAGIC Para responder a armadilha com o que **você viu**, e não com o que leu. Roda em tabelas e checkpoint descartáveis
# MAGIC (`lab_*`), sem tocar nas suas Bronzes, e apaga tudo no fim. Para rodar, mude o widget `laboratorio` para `sim`.
# MAGIC
# MAGIC 1. Carga A: landing do **EMSC** → `lab_emsc`, com o checkpoint `lab_compartilhado`. Funciona normalmente.
# MAGIC 2. Carga B: landing do **USGS** → `lab_usgs`, com o **mesmo** checkpoint. No teste do professor, no Free Edition,
# MAGIC    falhou com `LOCATION_OVERLAP`, citando um arquivo do EMSC. Veja o que acontece no seu.

# COMMAND ----------

def carga_lab(landing, tabela, ckpt):
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
        .option("cloudFiles.partitionColumns", "ano")
        .load(landing + "/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
     .writeStream.option("checkpointLocation", ckpt).trigger(availableNow=True).toTable(tabela)
    ).awaitTermination()


CKPT_LAB = f"/Volumes/{CATALOGO}/bronze/checkpoints/lab_compartilhado"
LAB_EMSC = f"{CATALOGO}.bronze.lab_emsc"
LAB_USGS = f"{CATALOGO}.bronze.lab_usgs"

if LAB:
    carga_lab(f"/Volumes/{CATALOGO}/bronze/landing/emsc", LAB_EMSC, CKPT_LAB)
    print("carga A (EMSC):", spark.table(LAB_EMSC).count(), "linhas")
    try:
        carga_lab(f"/Volumes/{CATALOGO}/bronze/landing/terremotos", LAB_USGS, CKPT_LAB)
        print("carga B (USGS) NÃO falhou. Linhas:", spark.table(LAB_USGS).count())
        print("colunas de lab_usgs:", spark.table(LAB_USGS).columns)
    except Exception as erro:
        print("carga B (USGS) falhou:", type(erro).__name__)
        print(str(erro)[:800])
else:
    print("laboratorio=nao: pulado")

# COMMAND ----------

# limpeza do laboratório (roda sempre: se não houver nada, não faz nada)
spark.sql(f"DROP TABLE IF EXISTS {LAB_EMSC}")
spark.sql(f"DROP TABLE IF EXISTS {LAB_USGS}")
try:
    dbutils.fs.rm(CKPT_LAB, recurse=True)
except Exception:
    pass
print("laboratório limpo")
