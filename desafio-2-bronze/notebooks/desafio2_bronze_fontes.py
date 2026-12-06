# Databricks notebook source
# MAGIC %md
# MAGIC # desafio2_bronze_fontes · qualquer fonte FDSN, da API até a Bronze
# MAGIC
# MAGIC **Lakehouse Sísmico · desafio 2 · "mesmo protocolo, outro sotaque"**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `fonte` (`usgs` ou `emsc`) · `ano` · `extrair` (`sim` ou `nao`) · `catalogo` (`sismos`, ou `workspace` no plano B da aula 1) |
# MAGIC | **Entra** | API FDSN da fonte (`/count` e `/query`) |
# MAGIC | **Sai** | 12 arquivos na landing da fonte + a tabela Bronze da fonte |
# MAGIC | **Regra** | o que muda de uma fonte para outra mora **só** no dicionário `FONTES`. As funções não sabem de onde o dado vem |
# MAGIC
# MAGIC | fonte | landing | checkpoint | tabela |
# MAGIC |---|---|---|---|
# MAGIC | `usgs` | `landing/terremotos/` (a da aula 2, intacta) | `checkpoints/terremotos_raw` | `terremotos_raw` |
# MAGIC | `emsc` | `landing/emsc/` | `checkpoints/emsc_raw` | `emsc_raw` |
# MAGIC
# MAGIC Este notebook substitui a ideia de "copiar o `01_extract` e o `02_bronze` e trocar a URL". Cópia funciona no
# MAGIC primeiro dia; no segundo, alguém corrige um bug numa cópia e esquece a outra.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O contrato de cada fonte
# MAGIC Tudo o que o `desafio2_00_contrato_emsc` descobriu e que afeta a **extração** vira configuração:
# MAGIC
# MAGIC | | USGS | EMSC | Como o código lida |
# MAGIC |---|---|---|---|
# MAGIC | `format` | `geojson` | `json` (sem ele, `/count` responde XML) | `cfg["format"]` |
# MAGIC | resposta do `/count` | `{count, maxAllowed}` | só `{count}` | `contagem.get("maxAllowed", cfg["limite"])` |
# MAGIC | limite por chamada | 20.000 (vem no `/count`) | 20.000 (não vem; está no erro 413) | `cfg["limite"]` |
# MAGIC | pedido grande demais | `400` | `413` | qualquer 4xx falha sem retry |
# MAGIC | `endtime` com data pura | exclusivo | **inclui o dia inteiro** | janela sempre com `T00:00:00` |
# MAGIC | instabilidade | rara | 502 frequente | retry em 429/5xx, 8 tentativas |
# MAGIC
# MAGIC Nomes de campo e formato de data (`id`/`unid`, ms/ISO) **não** entram aqui: a Bronze guarda como veio.

# COMMAND ----------

import os
import time

import requests
from pyspark.sql import functions as F

FONTES = {
    "usgs": {
        "api":     "https://earthquake.usgs.gov/fdsnws/event/1",
        "format":  "geojson",
        "limite":  20000,              # o /count também informa (maxAllowed); este é o plano B
        "landing": "terremotos",       # pasta da aula 2: mantida para não quebrar o que já existe
        "tabela":  "terremotos_raw",
    },
    "emsc": {
        "api":     "https://www.seismicportal.eu/fdsnws/event/1",
        "format":  "json",             # sem isso o /count responde XML
        "limite":  20000,              # não vem no /count; aparece na mensagem do 413
        "landing": "emsc",             # irmã de "terremotos", nunca dentro dela (ver célula 3)
        "tabela":  "emsc_raw",
    },
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Parâmetros
# MAGIC Parâmetro é uma decisão que muda entre execuções **sem mudar o código**:
# MAGIC - `fonte`: de onde vem. Tudo o mais (API, landing, checkpoint, tabela) é **derivado** dela, ninguém escolhe à mão.
# MAGIC - `ano`: a janela pedida. Trazer 2024 é rodar com outro valor.
# MAGIC - `extrair`: `nao` pula a API e só carrega o que já está na landing. Serve para o plano B, para reprocessar a
# MAGIC   Bronze sem baixar de novo e para quando a API está fora do ar.
# MAGIC - `catalogo`: `sismos` por padrão; quem seguiu o plano B da aula 1 usa `workspace`.

# COMMAND ----------

dbutils.widgets.dropdown("fonte", "emsc", list(FONTES))
dbutils.widgets.text("ano", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])
dbutils.widgets.text("catalogo", "sismos")

FONTE    = dbutils.widgets.get("fonte")
ANO      = int(dbutils.widgets.get("ano"))
EXTRAIR  = dbutils.widgets.get("extrair") == "sim"
CATALOGO = dbutils.widgets.get("catalogo")

cfg     = FONTES[FONTE]
LANDING = f"/Volumes/{CATALOGO}/bronze/landing/{cfg['landing']}"
CKPT    = f"/Volumes/{CATALOGO}/bronze/checkpoints/{cfg['tabela']}"   # um checkpoint POR TABELA, derivado dela
TABELA  = f"{CATALOGO}.bronze.{cfg['tabela']}"

print(f"fonte={FONTE}  ano={ANO}  extrair={EXTRAIR}")
print(f"  api     {cfg['api']}")
print(f"  landing {LANDING}/ano={ANO}/")
print(f"  ckpt    {CKPT}")
print(f"  tabela  {TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Garantir a estrutura
# MAGIC Mesma ideia da aula 2: o notebook não confia que alguém criou o caminho antes. Com `IF NOT EXISTS`, rodar de novo não muda nada.
# MAGIC
# MAGIC **Por que a landing do EMSC é `landing/emsc/` e não `landing/terremotos/emsc/`?** Porque o Auto Loader do USGS lê
# MAGIC `landing/terremotos/` **com todas as subpastas**. Se o EMSC morasse lá dentro, a próxima carga do USGS engoliria os
# MAGIC arquivos europeus para dentro de `terremotos_raw`. Pastas de entrada de fontes diferentes nunca ficam uma dentro da outra.

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Extração genérica: API → landing
# MAGIC As mesmas quatro decisões do `01_extract`, agora recebendo `cfg`:
# MAGIC 1. **Chamada que sabe falhar:** retry com espera crescente só em 429 e 5xx; 4xx (400 do USGS, 413 do EMSC) falha na hora.
# MAGIC 2. **Fatia por mês, conferida:** `/count` antes, comparação com o recebido depois.
# MAGIC 3. **Só grava o conferido:** arquivo incompleto nunca chega à landing.
# MAGIC 4. **Caminho determinístico:** `ano=2025/mes=07.geojson`. Rodar de novo sobrescreve, nunca duplica.
# MAGIC 5. **Repescagem:** o mês que falha mesmo depois de 8 tentativas entra numa nova rodada, depois de 60 s de pausa
# MAGIC    (até 3 rodadas). Só os meses que falharam são baixados de novo.

# COMMAND ----------

def chamar(cfg, endpoint, params, tentativas=8):
    """GET na API da fonte. Retry só para 429 (chamadas demais) e 5xx (servidor com problema)."""
    for i in range(tentativas):
        r = requests.get(f"{cfg['api']}/{endpoint}", params=params, timeout=180)
        if r.status_code == 429 or r.status_code >= 500:
            espera = min(2 ** i, 30)          # 1, 2, 4, 8, 16, 30, 30 s
            print(f"  {r.status_code} em /{endpoint}, nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        r.raise_for_status()                  # 400, 413 e outros 4xx: o pedido está errado, repetir não conserta
        return r
    r.raise_for_status()                      # esgotou as tentativas: falha com o último erro


def janela_do_mes(cfg, ano, mes):
    """Do dia 1 às 00:00 até o dia 1 do mês seguinte às 00:00. Sempre com hora (o EMSC trata data pura como o dia inteiro)."""
    fim = f"{ano + 1}-01-01" if mes == 12 else f"{ano}-{mes + 1:02d}-01"
    return {
        "format":       cfg["format"],
        "minmagnitude": 2.5,
        "orderby":      "time-asc",
        "starttime":    f"{ano}-{mes:02d}-01T00:00:00",
        "endtime":      f"{fim}T00:00:00",
    }


def extrair_mes(cfg, landing, ano, mes):
    janela   = janela_do_mes(cfg, ano, mes)
    contagem = chamar(cfg, "count", janela).json()
    limite   = contagem.get("maxAllowed", cfg["limite"])    # USGS informa; EMSC não
    if contagem["count"] > limite:
        raise ValueError(f"{contagem['count']} eventos passa do limite de {limite}: divida a janela")

    resposta  = chamar(cfg, "query", janela)
    recebidos = len(resposta.json()["features"])
    if recebidos != contagem["count"]:
        raise ValueError(f"/count disse {contagem['count']}, vieram {recebidos}")

    destino = f"{landing}/ano={ano}/mes={mes:02d}.geojson"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(resposta.content)                            # byte a byte, como veio
    return contagem["count"], recebidos


def extrair_ano(cfg, landing, ano, rodadas=3, pausa=60):
    """Extrai os 12 meses. Os meses que falham ganham nova rodada, depois de uma pausa (repescagem)."""
    pendentes, total, falhas = list(range(1, 13)), 0, []
    for rodada in range(1, rodadas + 1):
        if rodada > 1:
            print(f"\nrodada {rodada}: meses {pendentes} de novo, depois de {pausa}s de pausa")
            time.sleep(pausa)                                # dá tempo para o servidor se recuperar
        falhas = []
        print("          /count  recebidos")
        for mes in pendentes:
            try:
                esperado, recebidos = extrair_mes(cfg, landing, ano, mes)
                total += recebidos
                print(f"✓ {ano}-{mes:02d}  {esperado:>6,}  {recebidos:>6,}".replace(",", "."))
            except Exception as erro:
                falhas.append((mes, str(erro)))
                print(f"✗ {ano}-{mes:02d}  {erro}")
            time.sleep(1)                                    # educação com a API pública
        pendentes = [mes for mes, _ in falhas]
        if not pendentes:
            break
    print(f"\ntotal  {total:,} eventos".replace(",", "."))
    if falhas:
        raise Exception(f"{len(falhas)} mês(es) falharam depois de {rodadas} rodadas: {falhas}. "
                        "Rode de novo mais tarde: os meses já gravados são sobrescritos sem dano.")

# COMMAND ----------

if EXTRAIR:
    extrair_ano(cfg, LANDING, ANO)
else:
    print("extrair=nao: usando o que já está na landing")

arquivos = dbutils.fs.ls(f"{LANDING}/ano={ANO}/")
print(f"\nlanding: {len(arquivos)} arquivos · {sum(a.size for a in arquivos) / 1e6:.1f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Carga genérica: landing → Bronze (Auto Loader)
# MAGIC O mesmo `02_bronze`, com landing, checkpoint e tabela vindos de fora. A Bronze continua sendo um espelho fiel:
# MAGIC sem renomear, sem converter, sem filtrar. Só as duas colunas de auditoria.
# MAGIC
# MAGIC **A armadilha do checkpoint.** O checkpoint é a memória de **uma** consulta de streaming: quais arquivos ela já leu,
# MAGIC em que lote parou e (dentro dele, em `_schema`) qual schema inferiu. Se USGS e EMSC usassem o mesmo checkpoint,
# MAGIC a segunda fonte herdaria a memória da primeira. No Unity Catalog o Databricks barra com `LOCATION_OVERLAP`
# MAGIC (o laboratório do `desafio2_provas` mostra); fora dele, pode passar calado, com schema de uma fonte aplicado à outra.
# MAGIC O conserto é apagar o checkpoint e reprocessar tudo. Por isso aqui o checkpoint **deriva do nome da tabela**:
# MAGIC não existe jeito de duas fontes caírem no mesmo.

# COMMAND ----------

def carregar_bronze(landing, tabela, ckpt):
    antes = spark.table(tabela).count() if spark.catalog.tableExists(tabela) else 0
    (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine", "true")                       # 1 arquivo = 1 objeto
            .option("cloudFiles.inferColumnTypes", "true")     # array continua array, número continua número
            .option("cloudFiles.schemaLocation", f"{ckpt}/_schema")
            .option("cloudFiles.partitionColumns", "ano")      # pasta ano=2025 vira coluna
            .load(landing + "/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)                        # processa o que há e para
            .toTable(tabela)
    ).awaitTermination()

    r = (spark.table(tabela)
            .agg(F.count("*").alias("linhas"), F.sum(F.size("features")).alias("eventos"))
            .first())
    print(tabela)
    print(f"  nesta execução:     {r.linhas - antes} linhas")
    print(f"  total na tabela:    {r.linhas} linhas")
    print(f"  eventos (features): {r.eventos:,}".replace(",", "."))
    return r.linhas - antes


novas = carregar_bronze(LANDING, TABELA, CKPT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Conferências
# MAGIC As duas fontes trazem `metadata.count` na resposta, então a mesma conferência da aula 2 vale para qualquer uma.
# MAGIC Esperado: 12 linhas, todas com `bate = true`.

# COMMAND ----------

display(spark.sql(f"""
    SELECT regexp_extract(_source_file, 'mes=([0-9]+)', 1) AS mes,
           metadata.count                               AS diz_a_api,
           size(features)                               AS na_bronze,
           metadata.count = size(features)              AS bate
    FROM {TABELA}
    ORDER BY mes
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · O histórico
# MAGIC Versão 0 = `CREATE TABLE`; depois, uma ou mais `STREAMING UPDATE` da primeira carga (somam 12 linhas).
# MAGIC Uma segunda execução sem arquivo novo **não cria versão**: o Delta não registra commit vazio.
# MAGIC Rode este notebook de novo com `extrair=nao` e confira que a última versão continua a mesma.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Recomeçar do zero (só se precisar)
# MAGIC Tabela **e** checkpoint, juntos, da fonte escolhida no widget. Apagar só um deixa o par inconsistente:
# MAGIC só a tabela, e nada volta; só o checkpoint, e a tabela fica com 24 linhas. Tire o `#` das duas linhas para rodar.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {TABELA}")
# dbutils.fs.rm(CKPT, recurse=True)
