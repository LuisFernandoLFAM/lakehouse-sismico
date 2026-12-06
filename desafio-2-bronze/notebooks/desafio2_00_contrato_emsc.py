# Databricks notebook source
# MAGIC %md
# MAGIC # desafio2_00 · conhecer o contrato do EMSC antes de escrever o pipeline
# MAGIC
# MAGIC **Lakehouse Sísmico · desafio 2 · rode uma vez, antes do `desafio2_bronze_fontes`**
# MAGIC
# MAGIC No mundo real, ninguém escreve um pipeline para uma fonte nova sem antes **interrogar a fonte**.
# MAGIC "Segue o padrão FDSN" é uma promessa sobre os *endpoints*; não garante formato, nomes de campo, datas nem limites.
# MAGIC Este notebook faz as perguntas uma a uma, e cada resposta vira uma linha da tabela de contrato do formulário.
# MAGIC
# MAGIC | Pergunta | Célula |
# MAGIC |---|---|
# MAGIC | O Free Edition alcança o EMSC? | 1 |
# MAGIC | O `/count` responde o quê, com e sem `format`? | 2 |
# MAGIC | O `endtime` é exclusivo, como no USGS? | 3 |
# MAGIC | Qual o limite, e que erro vem quando passa dele? | 4 |
# MAGIC | Como é um evento por dentro? | 5 |
# MAGIC
# MAGIC Nada aqui grava em tabela ou volume: é só leitura da API.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Uma chamada com retry
# MAGIC O EMSC devolve **502 Bad Gateway** com frequência (nos testes de 05/12/2026, quase metade das chamadas, às vezes 4 seguidas).
# MAGIC 502 é erro do *servidor*, então tentar de novo resolve. A mesma regra do `01_extract`: retry só para 429 e 5xx.

# COMMAND ----------

import json
import time

import requests

EMSC = "https://www.seismicportal.eu/fdsnws/event/1"
USGS = "https://earthquake.usgs.gov/fdsnws/event/1"


def chamar(url, params, tentativas=8):
    for i in range(tentativas):
        r = requests.get(url, params=params, timeout=120)
        if r.status_code == 429 or r.status_code >= 500:
            espera = min(2 ** i, 30)
            print(f"  {r.status_code}, nova tentativa em {espera}s")
            time.sleep(espera)
            continue
        return r            # aqui NÃO chamamos raise_for_status: queremos ver os 4xx de propósito
    return r

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · O domínio está liberado?
# MAGIC O Free Edition só deixa sair para domínios confiáveis. Se esta célula der `ConnectionError`, o EMSC está bloqueado
# MAGIC no seu workspace: avise a turma antes de seguir.

# COMMAND ----------

r = chamar(f"{EMSC}/count", {"format": "json", "minmagnitude": 2.5,
                              "starttime": "2025-08-01T00:00:00", "endtime": "2025-08-02T00:00:00"})
print(r.status_code, r.text)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · O `/count` com e sem `format`
# MAGIC No USGS, o `/count` responde JSON. No EMSC, sem `format`, ele responde **XML**: `r.json()` quebraria.

# COMMAND ----------

julho = {"minmagnitude": 2.5, "starttime": "2025-07-01T00:00:00", "endtime": "2025-08-01T00:00:00"}

sem_format = chamar(f"{EMSC}/count", julho)
print("EMSC sem format :", sem_format.status_code, sem_format.headers.get("content-type"))
print(sem_format.text.strip())
print()
com_format = chamar(f"{EMSC}/count", {**julho, "format": "json"})
print("EMSC format=json:", com_format.status_code, com_format.json())
print("USGS            :", chamar(f"{USGS}/count", {**julho, "format": "geojson"}).json())

# COMMAND ----------

# MAGIC %md
# MAGIC Repare também na **forma** da resposta: o USGS devolve `{"count", "maxAllowed"}`; o EMSC devolve só `{"count"}`.
# MAGIC O limite do EMSC não vem na resposta, então o pipeline precisa saber dele de outro jeito (configuração da fonte).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · O `endtime` é exclusivo?
# MAGIC No USGS, `endtime=2025-08-01` significa "até 01/08 às 00:00", e os meses encostam sem sobrepor.
# MAGIC No EMSC, data pura no `endtime` inclui **o dia 01/08 inteiro**. Compare:

# COMMAND ----------

data_pura = chamar(f"{EMSC}/count", {"format": "json", "minmagnitude": 2.5,
                                     "starttime": "2025-07-01", "endtime": "2025-08-01"}).json()["count"]
com_hora  = com_format.json()["count"]
dia_0108  = chamar(f"{EMSC}/count", {"format": "json", "minmagnitude": 2.5,
                                     "starttime": "2025-08-01T00:00:00", "endtime": "2025-08-02T00:00:00"}).json()["count"]

print(f"julho com data pura : {data_pura}")
print(f"julho com T00:00:00 : {com_hora}")
print(f"diferença           : {data_pura - com_hora}")
print(f"eventos do dia 01/08: {dia_0108}")

# COMMAND ----------

# MAGIC %md
# MAGIC A diferença é exatamente o dia 01/08. Com data pura, **cada dia 1 entraria em dois meses**: duplicata na landing,
# MAGIC sem nenhum erro na tela. A solução é mandar sempre a hora (`T00:00:00`), que não muda nada no USGS.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · O limite
# MAGIC O ano inteiro passa de 20.000 eventos. O USGS responde **400**; o EMSC responde **413** (*Payload Too Large*).
# MAGIC Os dois são erros do *pedido*: repetir não conserta, então o pipeline não deve fazer retry neles.

# COMMAND ----------

ano = {"format": "json", "minmagnitude": 2.5, "starttime": "2025-01-01T00:00:00", "endtime": "2026-01-01T00:00:00"}
print("count do ano:", chamar(f"{EMSC}/count", ano).json())
r = chamar(f"{EMSC}/query", ano)
print(r.status_code)
print(r.text[:300])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Um evento por dentro

# COMMAND ----------

amostra = chamar(f"{EMSC}/query", {**julho, "format": "json", "orderby": "time-asc", "limit": 1}).json()
print("chaves do topo:", list(amostra.keys()))
print("metadata:", amostra["metadata"])
print()
print(json.dumps(amostra["features"][0], indent=2, ensure_ascii=False))

# COMMAND ----------

# MAGIC %md
# MAGIC Compare com o evento do USGS que você viu no `01_extract`:
# MAGIC
# MAGIC | | USGS | EMSC |
# MAGIC |---|---|---|
# MAGIC | id | `id` | `id`, repetido em `properties.unid` |
# MAGIC | horário | `time` em **milissegundos** desde 1970 | `time` em **texto ISO 8601** (`2025-07-01T00:07:57.0Z`) |
# MAGIC | revisão | `updated` (ms) | `lastupdate` (texto ISO) |
# MAGIC | lugar | `place` ("10 km SW of ...") | `flynn_region` (região Flinn-Engdahl, em maiúsculas) |
# MAGIC | tipo | `type` = `earthquake` | `evtype` = `ke` (*known earthquake*) |
# MAGIC | profundidade | `coordinates[2]` positiva | `properties.depth` positiva, mas `coordinates[2]` com **sinal invertido** |
# MAGIC | status | `automatic` / `reviewed` | não existe |
# MAGIC
# MAGIC **Nada disso é problema da Bronze.** A Bronze guarda a resposta como veio; traduzir nomes, datas e sinais é
# MAGIC trabalho da Silver (aula 3). O que importa para a Bronze são só as diferenças que afetam a **extração**:
# MAGIC `format`, forma do `/count`, `endtime`, limite e código de erro.
