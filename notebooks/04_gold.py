# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · a camada Gold do pipeline
# MAGIC
# MAGIC **Lakehouse Sísmico · notebook de produção · roda na task de Gold do Job**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `sismos.silver.eventos` (as duas fontes, uma linha por terremoto) |
# MAGIC | **Sai** | `terremotos_por_mes`, `terremotos_por_magnitude` e `terremotos_por_regiao`, em `sismos.gold` |
# MAGIC | **Filtro** | só `tipo = 'earthquake'`: a pergunta é sobre terremoto |
# MAGIC | **Regra** | `CREATE OR REPLACE`: as três tabelas são recalculadas inteiras a cada execução |
# MAGIC | **Para o Job** | se as tabelas não somarem o mesmo que a Silver, o notebook **falha** de propósito (parte 4) |
# MAGIC
# MAGIC A pergunta de negócio: **onde o chão treme, com que força, com que frequência, e quanto a primeira estimativa
# MAGIC erra.** Este notebook responde as três primeiras:
# MAGIC
# MAGIC | Pergunta | Tabela | Grão (uma linha é...) |
# MAGIC |---|---|---|
# MAGIC | Com que frequência? | `terremotos_por_mes` | um mês, de uma fonte |
# MAGIC | Com que força? | `terremotos_por_magnitude` | um grau inteiro de magnitude, de uma fonte |
# MAGIC | Onde? | `terremotos_por_regiao` | uma região, de uma fonte |
# MAGIC
# MAGIC ### Notebook de produção contra notebook de análise
# MAGIC Este notebook roda **todo dia, sozinho**, dentro do Job. Por isso ele só tem o que cria as tabelas e uma
# MAGIC conferência que protege o resultado. Consultas de leitura (`SELECT` para olhar o resultado, as fontes lado a
# MAGIC lado, o top 5) gastariam processamento a cada execução, e ninguém veria o resultado dentro do Job.
# MAGIC
# MAGIC As análises ficam no `05_gold_desafio`, que você abre quando quer **olhar** os dados. Os markdowns podem ficar
# MAGIC aqui à vontade: texto não usa processamento.
# MAGIC
# MAGIC ### Por que recalcular inteira
# MAGIC Na Bronze e na Silver o curso evitou reprocessar. Na Gold, recriar tudo é a escolha certa: as tabelas são
# MAGIC **pequenas** (dezenas de linhas) e **derivadas** (tudo dá para refazer a partir da Silver em segundos). O Delta
# MAGIC guarda as versões anteriores mesmo assim. E o `CREATE OR REPLACE` é melhor que `DROP` + `CREATE`: a tabela nunca
# MAGIC deixa de existir no meio da troca, e quem consulta durante a troca vê a versão anterior inteira.
# MAGIC
# MAGIC ### As fontes nunca são somadas
# MAGIC A `fonte` entra no grão das três tabelas. O mesmo terremoto grande está no USGS e no EMSC; somar contaria duas
# MAGIC vezes. O `COMMENT` de cada tabela repete o aviso, e ele aparece no Catalog Explorer para quem for usar o dado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Garantir o schema
# MAGIC O notebook não confia que alguém criou o schema antes. Com `IF NOT EXISTS`, rodar de novo não muda nada.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS sismos;
# MAGIC CREATE SCHEMA  IF NOT EXISTS sismos.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Com que frequência: `terremotos_por_mes`
# MAGIC Uma linha por mês e por fonte (24 linhas). `date_trunc('MONTH', ...)` leva cada data para o primeiro dia do
# MAGIC seu mês, e o `CAST(... AS DATE)` tira a hora.
# MAGIC
# MAGIC `count_if` conta as linhas em que a condição é verdadeira: dá várias contagens numa passada só pela Silver.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
# MAGIC COMMENT 'Terremotos de magnitude >= 2,5 por mês (UTC) e por fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT CAST(date_trunc('MONTH', evento_em) AS DATE) AS mes,
# MAGIC        fonte,
# MAGIC        count(*)                                    AS terremotos,
# MAGIC        round(avg(magnitude), 2)                    AS magnitude_media,
# MAGIC        max(magnitude)                              AS magnitude_max,
# MAGIC        count_if(magnitude >= 5)                    AS m5_ou_mais
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Com que força: `terremotos_por_magnitude`
# MAGIC Uma linha por grau inteiro de magnitude e por fonte.
# MAGIC
# MAGIC - **Grau inteiro:** `floor(magnitude)` arredonda para baixo (4,7 vira 4). O `CAST(... AS INT)` deixa o número
# MAGIC   inteiro.
# MAGIC - **Armadilha do grau 2:** a Silver começa em magnitude 2,5, então o grau 2 só tem a metade de cima da faixa
# MAGIC   (2,5 a 2,9). Ele parece menor do que é.
# MAGIC - **Percentual dentro da fonte:** `sum(count(*)) OVER (PARTITION BY fonte)` é uma **função de janela**. Cada
# MAGIC   linha continua existindo (diferente do `GROUP BY`, que junta linhas) e "enxerga" o total da sua fonte. É como
# MAGIC   calcular a porcentagem de cada aluno dentro da sua própria turma. Sem o `PARTITION BY fonte`, o EMSC, com quase
# MAGIC   o triplo de linhas, engoliria o USGS no denominador.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
# MAGIC COMMENT 'Terremotos por grau inteiro de magnitude (floor) e por fonte, com o percentual de cada grau dentro da sua fonte. Não some as fontes: o mesmo evento está nas duas. O grau 2 só cobre 2,5 a 2,9. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT CAST(floor(magnitude) AS INT)                                       AS grau,
# MAGIC        fonte,
# MAGIC        count(*)                                                            AS terremotos,
# MAGIC        round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 2)  AS pct_na_fonte
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY grau, fonte;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Onde: `terremotos_por_regiao`
# MAGIC Uma linha por região e por fonte. A região não existe pronta na Silver: ela é extraída do texto livre `lugar`,
# MAGIC que tem formatos diferentes em cada fonte (`132 km E of Tatsugō, Japan` no USGS, `OFF EAST COAST OF KAMCHATKA`
# MAGIC no EMSC). A regra tem 5 etapas, uma por bloco `WITH`:
# MAGIC
# MAGIC | Etapa | O que faz | Exemplo |
# MAGIC |---|---|---|
# MAGIC | 1 | Texto depois da última vírgula, sem espaços, em maiúsculas | `Tatsugō, Japan` vira `JAPAN` |
# MAGIC | 2 | Tira o "EARTHQUAKE" dos terremotos com nome (USGS) | `RUSSIA EARTHQUAKE` vira `RUSSIA` |
# MAGIC | 3 | Expande as abreviações do EMSC | `P.N.G.` vira `PAPUA NEW GUINEA` |
# MAGIC | 4 | Tira as palavras de direção do começo | `OFF EAST COAST OF KAMCHATKA` vira `KAMCHATKA` |
# MAGIC | 5 | Tira o "REGION" do fim | `JAPAN REGION` vira `JAPAN` |
# MAGIC
# MAGIC - **Etapa 1:** `split(lugar, ',')` corta o texto a cada vírgula e devolve um **array** (uma lista dentro de uma
# MAGIC   célula). `element_at(..., -1)` pega o último pedaço. Sem vírgula, o array tem um item só, e a regra funciona
# MAGIC   igual. As maiúsculas fazem as fontes "conversarem": o USGS escreve `Indonesia` e o EMSC `INDONESIA`.
# MAGIC - **Etapas 2 a 5:** `regexp_replace(texto, padrão, substituto)` é um "localizar e substituir" com padrão.
# MAGIC   `^` é o começo do texto, `$` é o fim, `(A|B)` é A ou B, `?` é opcional, `.*` é qualquer coisa e `[.]` é um
# MAGIC   ponto de verdade.
# MAGIC
# MAGIC **Imperfeito de propósito:** a regra não traduz região sísmica em país (isso pediria uma tabela de centenas de
# MAGIC regiões Flinn-Engdahl). O USGS diz `RUSSIA`; o EMSC divide a mesma área em `KAMCHATKA` e `KURIL ISLANDS`. O USGS
# MAGIC também dá estados americanos no lugar do país (`ALASKA`). Dentro de cada fonte a contagem é consistente; entre
# MAGIC as fontes, comparar regiões exige cuidado. O `COMMENT` da tabela registra essa decisão.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
# MAGIC COMMENT 'Terremotos por região e por fonte. Região extraída do lugar: texto após a última vírgula, em maiúsculas, sem palavras de direção, sem REGION e com abreviações expandidas. USGS usa país (ou estado dos EUA) e EMSC usa região sísmica (Flinn-Engdahl): compare regiões entre fontes com cuidado. Ordene por m5_ou_mais: abaixo de 5, a contagem mede onde há sismógrafo. Não some as fontes. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC WITH etapa1 AS (   -- depois da última vírgula, sem espaços, em maiúsculas
# MAGIC   SELECT fonte, magnitude, profundidade_km,
# MAGIC          upper(trim(element_at(split(lugar, ','), -1))) AS r1
# MAGIC   FROM sismos.silver.eventos
# MAGIC   WHERE tipo = 'earthquake'
# MAGIC ),
# MAGIC etapa2 AS (        -- tira o "EARTHQUAKE" dos terremotos com nome (USGS)
# MAGIC   SELECT *, regexp_replace(r1, ' EARTHQUAKE$', '') AS r2
# MAGIC   FROM etapa1
# MAGIC ),
# MAGIC etapa3 AS (        -- expande as abreviações do EMSC
# MAGIC   SELECT *, regexp_replace(regexp_replace(r2, '^P[.]N[.]G[.]$', 'PAPUA NEW GUINEA'),
# MAGIC                            ' IS[.]$', ' ISLANDS') AS r3
# MAGIC   FROM etapa2
# MAGIC ),
# MAGIC etapa4 AS (        -- tira as direções: "OFF EAST COAST OF", "EAST OF", "SOUTH OF THE"
# MAGIC   SELECT *, regexp_replace(regexp_replace(r3, '^(NEAR|OFF) .*COAST OF ', ''),
# MAGIC                            '^(NORTH|SOUTH|EAST|WEST)(EAST|WEST)? OF (THE )?', '') AS r4
# MAGIC   FROM etapa3
# MAGIC ),
# MAGIC etapa5 AS (        -- tira o "REGION" do fim
# MAGIC   SELECT *, trim(regexp_replace(r4, ' REGION$', '')) AS regiao
# MAGIC   FROM etapa4
# MAGIC )
# MAGIC SELECT regiao,
# MAGIC        fonte,
# MAGIC        count(*)                          AS terremotos,
# MAGIC        count_if(magnitude >= 5)          AS m5_ou_mais,
# MAGIC        max(magnitude)                    AS magnitude_max,
# MAGIC        round(avg(profundidade_km), 1)    AS profundidade_media_km
# MAGIC FROM etapa5
# MAGIC GROUP BY regiao, fonte;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência que para o Job
# MAGIC Por fonte, quatro números têm que ser iguais: os terremotos da Silver e a soma de `terremotos` em cada uma das
# MAGIC três Gold. Se uma consulta perder ou duplicar linha (um filtro a mais, uma região esquecida), a soma denuncia.
# MAGIC
# MAGIC Num notebook que alguém olha, bastaria mostrar a tabela da conferência. Num **Job**, ninguém olha: uma conferência
# MAGIC que só mostra o resultado passaria em branco. Por isso aqui ela usa `assert_true`: se a condição for falsa, a
# MAGIC função **dá erro**, a task de Gold fica vermelha e o Job avisa. Melhor um Job falhando do que uma tabela errada
# MAGIC sendo usada em silêncio.
# MAGIC
# MAGIC Quando tudo bate, a célula termina sem erro (e mostra uma coluna vazia, que é o retorno normal do
# MAGIC `assert_true`). O custo é pequeno: quatro contagens sobre tabelas já prontas.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH silver AS (
# MAGIC   SELECT fonte, count(*) AS na_silver
# MAGIC   FROM sismos.silver.eventos
# MAGIC   WHERE tipo = 'earthquake'
# MAGIC   GROUP BY fonte
# MAGIC ),
# MAGIC por_mes AS (
# MAGIC   SELECT fonte, sum(terremotos) AS gold_mes FROM sismos.gold.terremotos_por_mes GROUP BY fonte
# MAGIC ),
# MAGIC por_magnitude AS (
# MAGIC   SELECT fonte, sum(terremotos) AS gold_magnitude FROM sismos.gold.terremotos_por_magnitude GROUP BY fonte
# MAGIC ),
# MAGIC por_regiao AS (
# MAGIC   SELECT fonte, sum(terremotos) AS gold_regiao FROM sismos.gold.terremotos_por_regiao GROUP BY fonte
# MAGIC )
# MAGIC SELECT fonte,
# MAGIC        assert_true(na_silver = gold_mes AND na_silver = gold_magnitude AND na_silver = gold_regiao,
# MAGIC                    'A Gold não soma o mesmo que a Silver nesta fonte') AS conferencia
# MAGIC FROM silver
# MAGIC JOIN por_mes       USING (fonte)
# MAGIC JOIN por_magnitude USING (fonte)
# MAGIC JOIN por_regiao    USING (fonte);