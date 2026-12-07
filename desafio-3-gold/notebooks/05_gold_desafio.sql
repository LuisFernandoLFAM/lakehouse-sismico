-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05_gold_desafio · com que força e onde
-- MAGIC
-- MAGIC **Lakehouse Sísmico · desafio 3 · notebook só de SQL**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | **Entra** | `sismos.silver.eventos` (as duas fontes, uma linha por terremoto) |
-- MAGIC | **Sai** | `sismos.gold.terremotos_por_magnitude` e `sismos.gold.terremotos_por_regiao` |
-- MAGIC | **Filtro** | só `tipo = 'earthquake'`: a pergunta é sobre terremoto, não sobre explosão de mina |
-- MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
-- MAGIC | **Pré-requisito** | o `03_silver` rodado com as duas fontes e o `04_gold` rodado (a conferência do fim usa a `terremotos_por_mes`) |
-- MAGIC
-- MAGIC A pergunta de negócio do curso é: **onde o chão treme, com que força, com que frequência, e quanto a primeira
-- MAGIC estimativa erra.** O `04_gold` respondeu "com que frequência". Este notebook responde mais duas:
-- MAGIC
-- MAGIC | Pergunta | Tabela | Grão (uma linha é...) |
-- MAGIC |---|---|---|
-- MAGIC | Com que força? | `terremotos_por_magnitude` | um grau inteiro de magnitude, de uma fonte |
-- MAGIC | Onde? | `terremotos_por_regiao` | uma região, de uma fonte |
-- MAGIC
-- MAGIC **Conceito: grão.** O grão é a resposta para "o que é uma linha desta tabela?". A Silver tem uma linha por
-- MAGIC terremoto, o grão mais fino. Cada Gold **agrupa** esses terremotos num nível acima (por grau, por região).
-- MAGIC Agrupar sempre dá; o caminho contrário, não. Por isso a Silver guarda o detalhe e a Gold guarda o resumo.
-- MAGIC
-- MAGIC **Conceito: as fontes nunca são somadas.** A `fonte` entra no grão das duas tabelas. O mesmo terremoto grande
-- MAGIC está no USGS e no EMSC; somar as fontes contaria esse terremoto duas vezes.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 0 · Garantir o schema
-- MAGIC Mesma ideia das outras camadas: o notebook não confia que alguém criou o schema antes. Com `IF NOT EXISTS`,
-- MAGIC rodar de novo não muda nada.

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS sismos;
CREATE SCHEMA  IF NOT EXISTS sismos.gold;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1 · Com que força: `terremotos_por_magnitude`
-- MAGIC
-- MAGIC ### O grau inteiro
-- MAGIC `floor(magnitude)` arredonda **para baixo**: 4,7 vira grau 4, e 5,2 vira grau 5. O `CAST(... AS INT)` só
-- MAGIC transforma o resultado (que vem como número decimal, 4.0) num inteiro (4).
-- MAGIC
-- MAGIC **Armadilha do grau 2.** A Silver só tem terremotos a partir de magnitude 2,5. Então o grau 2 tem só a
-- MAGIC **metade de cima** da faixa (2,5 a 2,9), enquanto os outros graus têm a faixa inteira (3,0 a 3,9, por exemplo).
-- MAGIC O grau 2 parece menor do que é de verdade. Isso importa na leitura da parte 2.
-- MAGIC
-- MAGIC ### O percentual dentro da fonte: função de janela
-- MAGIC O desafio pede "o percentual que cada grau representa **dentro da sua fonte**". Cada linha precisa saber o
-- MAGIC total da sua fonte, sem deixar de ser uma linha. Um exemplo simples, com duas turmas de escola:
-- MAGIC
-- MAGIC | Turma | Aluno | Notas | Total da turma | % na turma |
-- MAGIC |---|---|---|---|---|
-- MAGIC | A | Ana | 30 | 100 | 30% |
-- MAGIC | A | Bia | 70 | 100 | 70% |
-- MAGIC | B | Caio | 50 | 200 | 25% |
-- MAGIC | B | Davi | 150 | 200 | 75% |
-- MAGIC
-- MAGIC - O `GROUP BY` **junta** linhas: Ana e Bia virariam uma linha só.
-- MAGIC - A **função de janela** (`... OVER (...)`) não junta nada: cada linha continua lá e só "enxerga" um cálculo
-- MAGIC   feito sobre o seu grupo.
-- MAGIC - O `PARTITION BY` diz qual é o grupo. No exemplo, `PARTITION BY turma`.
-- MAGIC
-- MAGIC No Excel, seria uma coluna com `=C2/SOMASES(C:C; A:A; A2)`.
-- MAGIC
-- MAGIC Aqui, a "turma" é a **fonte** e cada "aluno" é um **grau**. A expressão
-- MAGIC `sum(count(*)) OVER (PARTITION BY fonte)` faz duas coisas, de dentro para fora:
-- MAGIC 1. `count(*)`: quantos terremotos tem aquele grau, naquela fonte (o "notas" do aluno).
-- MAGIC 2. `sum(...) OVER (PARTITION BY fonte)`: soma essas contagens de todos os graus **da mesma fonte** (o "total
-- MAGIC    da turma").
-- MAGIC
-- MAGIC ### Por que `CREATE OR REPLACE` e não `MERGE`
-- MAGIC Na Bronze e na Silver o curso evitou reprocessar. Na Gold, recriar tudo é a escolha certa: a tabela é
-- MAGIC **pequena** (14 linhas) e **derivada** (tudo dá para refazer a partir da Silver em segundos). E o
-- MAGIC `CREATE OR REPLACE` é melhor que `DROP` + `CREATE`: a tabela nunca deixa de existir no meio da troca.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
COMMENT 'Terremotos por grau inteiro de magnitude (floor) e por fonte, com o percentual de cada grau dentro da sua fonte. Não some as fontes: o mesmo evento está nas duas. O grau 2 só cobre 2,5 a 2,9. Origem: sismos.silver.eventos, tipo = earthquake'
AS
SELECT CAST(floor(magnitude) AS INT)                                       AS grau,
       fonte,
       count(*)                                                            AS terremotos,
       -- percentual dentro da fonte: a contagem do grau dividida pelo total da fonte
       round(100 * count(*) / sum(count(*)) OVER (PARTITION BY fonte), 2)  AS pct_na_fonte
FROM sismos.silver.eventos
WHERE tipo = 'earthquake'
GROUP BY grau, fonte;

SELECT * FROM sismos.gold.terremotos_por_magnitude ORDER BY fonte, grau;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2 · As fontes lado a lado e a lei de Gutenberg-Richter
-- MAGIC
-- MAGIC A Gold guarda uma linha por grau **e por fonte**: o formato certo para guardar. Para **ler**, fica mais fácil
-- MAGIC com as fontes em colunas. O `FILTER (WHERE ...)` faz isso sem `PIVOT`: cada soma olha só as linhas da sua fonte.
-- MAGIC
-- MAGIC A **lei de Gutenberg-Richter** diz que, a cada grau a menos, existem uns **10 vezes mais** terremotos. Para
-- MAGIC testar, cada grau é dividido pelo grau de cima. Isso pede outra função de janela, a `lead`.
-- MAGIC
-- MAGIC ### `lead`: olhar a linha de baixo
-- MAGIC Numa fila ordenada, `lead(coluna)` devolve o valor da **próxima** linha. Exemplo simples, com vendas por mês:
-- MAGIC
-- MAGIC | Mês | Vendas | `lead(vendas) OVER (ORDER BY mês)` |
-- MAGIC |---|---|---|
-- MAGIC | jan | 100 | 120 (o valor de fev) |
-- MAGIC | fev | 120 | 90 (o valor de mar) |
-- MAGIC | mar | 90 | nulo (não há próxima linha) |
-- MAGIC
-- MAGIC Com a tabela ordenada por grau, `lead(usgs) OVER (ORDER BY grau)` é a contagem do grau de cima. Dividindo,
-- MAGIC sai "quantas vezes mais terremotos este grau tem do que o grau acima". O `WITH` monta a tabela lado a lado
-- MAGIC primeiro, como uma coluna auxiliar no Excel, e a consulta de baixo faz as divisões.

-- COMMAND ----------

WITH lado_a_lado AS (
  SELECT grau,
         sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
         sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc
  FROM sismos.gold.terremotos_por_magnitude
  GROUP BY grau
)
SELECT grau,
       usgs,
       round(usgs / lead(usgs) OVER (ORDER BY grau), 1) AS usgs_vezes_o_grau_acima,
       emsc,
       round(emsc / lead(emsc) OVER (ORDER BY grau), 1) AS emsc_vezes_o_grau_acima
FROM lado_a_lado
ORDER BY grau;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Leitura (execução de 07/12/2026)
-- MAGIC
-- MAGIC - **Do grau 7 até o 4, as duas fontes obedecem à lei:** de 8 a 15 vezes mais terremotos por grau a menos,
-- MAGIC   perto dos "uns 10". Terremoto grande, a rede global inteira registra.
-- MAGIC - **O USGS quebra no grau 3:** tem **menos** terremotos de grau 3 do que de grau 4 (cerca de 0,3 vez), o
-- MAGIC   contrário da lei. Fora dos EUA, o USGS não cataloga a maior parte dos terremotos abaixo de 4.
-- MAGIC - **O EMSC aguenta um grau a mais:** no grau 3 ainda cresce (cerca de 2,4 vezes), mas bem menos que 10. Ele recebe
-- MAGIC   as redes regionais da Europa e do Mediterrâneo, que registram terremotos menores, mas não cobre o mundo todo
-- MAGIC   nesse tamanho.
-- MAGIC - **O grau 2 não entra na comparação:** ele só tem a faixa de 2,5 a 2,9 (a armadilha da parte 1).
-- MAGIC
-- MAGIC O nome disso em sismologia é **magnitude de completude**: o menor grau a partir do qual um catálogo registra
-- MAGIC praticamente todos os terremotos. Abaixo dela, contar terremoto mede onde há sismógrafo, e não onde o chão
-- MAGIC treme. É o **viés de detecção** da aula 3, medido grau a grau.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3 · Onde: `terremotos_por_regiao`
-- MAGIC
-- MAGIC ### O problema: a região está escondida em textos diferentes
-- MAGIC A Silver não tem uma coluna "região". Tem a coluna `lugar`, texto livre, num formato diferente em cada fonte:
-- MAGIC
-- MAGIC | Fonte | Padrão | Exemplo | A região está... |
-- MAGIC |---|---|---|---|
-- MAGIC | USGS | distância de uma cidade, país | `132 km E of Tatsugō, Japan` | depois da última vírgula |
-- MAGIC | USGS | terremoto com nome | `2025 Kamchatka Peninsula, Russia Earthquake` | depois da última vírgula, sem o "Earthquake" |
-- MAGIC | USGS | nome de região, sem vírgula | `south of the Fiji Islands` | no texto inteiro, com palavras sobrando |
-- MAGIC | EMSC | REGIÃO, PAÍS | `MINDANAO, PHILIPPINES` · `NEW BRITAIN REGION, P.N.G.` | depois da última vírgula (às vezes abreviado) |
-- MAGIC | EMSC | região Flinn-Engdahl, sem vírgula | `OFF EAST COAST OF KAMCHATKA` | no texto inteiro, com palavras sobrando |
-- MAGIC
-- MAGIC Medido na Silver: no EMSC, 43% dos terremotos não têm vírgula no `lugar` (34.389 de 79.401). No USGS, 10%
-- MAGIC (2.829 de 29.081).
-- MAGIC
-- MAGIC ### A regra, em 5 etapas
-- MAGIC A ideia central é a de um endereço: em `Rua das Flores, 123, São José dos Campos, SP`, o estado é o que vem
-- MAGIC **depois da última vírgula**. Com a maior parte dos lugares é igual. Depois disso, uma limpeza:
-- MAGIC
-- MAGIC | Etapa | O que faz | Exemplo |
-- MAGIC |---|---|---|
-- MAGIC | 1 | Pega o que vem depois da última vírgula, tira espaços e põe em maiúsculas | `Tatsugō, Japan` vira `JAPAN` |
-- MAGIC | 2 | Tira o "EARTHQUAKE" dos terremotos com nome | `RUSSIA EARTHQUAKE` vira `RUSSIA` |
-- MAGIC | 3 | Expande as abreviações do EMSC | `P.N.G.` vira `PAPUA NEW GUINEA` · `ALEUTIAN IS.` vira `ALEUTIAN ISLANDS` |
-- MAGIC | 4 | Tira as palavras de direção do começo | `OFF EAST COAST OF KAMCHATKA` vira `KAMCHATKA` · `SOUTH OF THE FIJI ISLANDS` vira `FIJI ISLANDS` |
-- MAGIC | 5 | Tira o "REGION" do fim | `JAPAN REGION` vira `JAPAN` |
-- MAGIC
-- MAGIC **Conceito: array.** A etapa 1 usa `split(lugar, ',')`, que corta o texto a cada vírgula e devolve um
-- MAGIC **array**: uma lista de pedaços dentro de uma única célula, como a coluna `features` da Bronze.
-- MAGIC `element_at(array, -1)` pega o último pedaço (o `-1` conta do fim). Quando não há vírgula, o array tem um item
-- MAGIC só, e o último item é o próprio texto: a mesma regra funciona sem exceção.
-- MAGIC
-- MAGIC | Etapa 1 com `MINDANAO, PHILIPPINES` | Resultado |
-- MAGIC |---|---|
-- MAGIC | `split(lugar, ',')` | `["MINDANAO", " PHILIPPINES"]` |
-- MAGIC | `element_at(..., -1)` | `" PHILIPPINES"` |
-- MAGIC | `trim(...)` e `upper(...)` | `PHILIPPINES` |
-- MAGIC
-- MAGIC **Por que maiúsculas:** o USGS escreve `Indonesia` e o EMSC escreve `INDONESIA`. Sem padronizar, as duas fontes
-- MAGIC parecem falar de lugares diferentes.
-- MAGIC
-- MAGIC ### O `regexp_replace`: localizar e substituir com padrão
-- MAGIC Funciona como o **Localizar e substituir** do Excel, mas o "localizar" aceita um padrão em vez de uma palavra
-- MAGIC exata: `regexp_replace(texto, padrão, substituto)`. Os símbolos usados aqui:
-- MAGIC
-- MAGIC | Símbolo | Significado | Exemplo |
-- MAGIC |---|---|---|
-- MAGIC | `^` | começo do texto | `^EAST OF ` só pega "EAST OF " no começo |
-- MAGIC | `$` | fim do texto | ` REGION$` só pega " REGION" no fim |
-- MAGIC | `(A\|B)` | A ou B | `(NEAR\|OFF)` pega "NEAR" ou "OFF" |
-- MAGIC | `?` | o item anterior é opcional | `(THE )?` pega "THE " se existir |
-- MAGIC | `.*` | qualquer coisa | `OFF .*COAST OF ` pega "OFF EAST COAST OF " |
-- MAGIC | `[.]` | um ponto de verdade | `P[.]N[.]G[.]` pega "P.N.G." |
-- MAGIC
-- MAGIC ### O `WITH`: uma etapa por bloco
-- MAGIC `WITH etapa1 AS (...)` cria uma "tabela temporária" que só existe durante a consulta. Cada etapa da limpeza
-- MAGIC ganha o seu bloco, como colunas auxiliares no Excel, em vez de uma fórmula gigante numa célula só. Fica fácil
-- MAGIC ler, testar e mudar uma etapa sem mexer nas outras.
-- MAGIC
-- MAGIC ### O que ficou imperfeito de propósito
-- MAGIC A regra **não** traduz região sísmica em país. Isso exigiria uma tabela com centenas de regiões Flinn-Engdahl,
-- MAGIC e o ganho não paga o custo neste desafio. Consequências conhecidas:
-- MAGIC - **Kamchatka:** o USGS diz `RUSSIA`; o EMSC divide a mesma área em `KAMCHATKA` e `KURIL ISLANDS`. Os números
-- MAGIC   batem: em magnitude 5 ou mais, `KAMCHATKA` (359) mais `KURIL ISLANDS` (146) dá 505 no EMSC, contra 510 de
-- MAGIC   `RUSSIA` no USGS. O USGS usa geografia **política** (país); o EMSC usa geografia **sísmica**.
-- MAGIC - **Estados americanos:** o USGS dá o estado no lugar do país (`ALASKA`), e ele vira uma região.
-- MAGIC - **Partes de uma mesma estrutura:** `SOUTHERN MID-ATLANTIC RIDGE` e `CENTRAL MID-ATLANTIC RIDGE` ficam
-- MAGIC   separadas. São trechos diferentes da dorsal, e separar não está errado.
-- MAGIC
-- MAGIC Comparar regiões **entre** as fontes exige cuidado: o nome pode ser diferente para o mesmo lugar. Dentro de
-- MAGIC cada fonte, a contagem é consistente.

-- COMMAND ----------

CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
COMMENT 'Terremotos por região e por fonte. Região extraída do lugar: texto após a última vírgula, em maiúsculas, sem palavras de direção, sem REGION e com abreviações expandidas. USGS usa país (ou estado dos EUA) e EMSC usa região sísmica (Flinn-Engdahl): compare regiões entre fontes com cuidado. Não some as fontes. Origem: sismos.silver.eventos, tipo = earthquake'
AS
WITH etapa1 AS (   -- depois da última vírgula, sem espaços, em maiúsculas
  SELECT fonte, magnitude, profundidade_km,
         upper(trim(element_at(split(lugar, ','), -1))) AS r1
  FROM sismos.silver.eventos
  WHERE tipo = 'earthquake'
),
etapa2 AS (        -- tira o "EARTHQUAKE" dos terremotos com nome (USGS)
  SELECT *, regexp_replace(r1, ' EARTHQUAKE$', '') AS r2
  FROM etapa1
),
etapa3 AS (        -- expande as abreviações do EMSC
  SELECT *, regexp_replace(regexp_replace(r2, '^P[.]N[.]G[.]$', 'PAPUA NEW GUINEA'),
                           ' IS[.]$', ' ISLANDS') AS r3
  FROM etapa2
),
etapa4 AS (        -- tira as direções: "OFF EAST COAST OF", "EAST OF", "SOUTH OF THE"
  SELECT *, regexp_replace(regexp_replace(r3, '^(NEAR|OFF) .*COAST OF ', ''),
                           '^(NORTH|SOUTH|EAST|WEST)(EAST|WEST)? OF (THE )?', '') AS r4
  FROM etapa3
),
etapa5 AS (        -- tira o "REGION" do fim
  SELECT *, trim(regexp_replace(r4, ' REGION$', '')) AS regiao
  FROM etapa4
)
SELECT regiao,
       fonte,
       count(*)                          AS terremotos,
       count_if(magnitude >= 5)          AS m5_ou_mais,
       max(magnitude)                    AS magnitude_max,
       round(avg(profundidade_km), 1)    AS profundidade_media_km
FROM etapa5
GROUP BY regiao, fonte;

SELECT * FROM sismos.gold.terremotos_por_regiao ORDER BY m5_ou_mais DESC LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4 · Top 5 regiões por terremotos de magnitude 5 ou mais, em cada fonte
-- MAGIC
-- MAGIC "Top 5 **em cada fonte**" é um ranking dentro de cada grupo. Um `ORDER BY ... LIMIT 5` não serve: ele daria as 5
-- MAGIC primeiras no geral, misturando as fontes. Mais uma função de janela resolve, a `row_number`.
-- MAGIC
-- MAGIC ### `row_number`: numerar dentro de cada grupo
-- MAGIC Voltando às turmas: `row_number() OVER (PARTITION BY turma ORDER BY notas DESC)` dá 1 para o melhor aluno de
-- MAGIC **cada** turma, 2 para o segundo, e assim por diante. A numeração recomeça a cada turma.
-- MAGIC
-- MAGIC | Turma | Aluno | Notas | Posição na turma |
-- MAGIC |---|---|---|---|
-- MAGIC | A | Bia | 70 | 1 |
-- MAGIC | A | Ana | 30 | 2 |
-- MAGIC | B | Davi | 150 | 1 |
-- MAGIC | B | Caio | 50 | 2 |
-- MAGIC
-- MAGIC ### Primeiro numera, depois filtra
-- MAGIC Por que não um `WHERE posicao <= 5` direto? Porque o SQL calcula o `WHERE` **antes** das funções de janela:
-- MAGIC na hora do `WHERE`, a coluna `posicao` ainda não existe. Por isso a consulta tem duas etapas: o `WITH ranking`
-- MAGIC numera as regiões de cada fonte, e a consulta de baixo filtra as posições de 1 a 5. (O Databricks também aceita
-- MAGIC um atalho, o `QUALIFY`, que faz as duas etapas numa só. A forma com `WITH` funciona em qualquer banco de dados.)
-- MAGIC
-- MAGIC Em caso de empate em `m5_ou_mais`, o total de terremotos desempata.

-- COMMAND ----------

WITH ranking AS (
  SELECT fonte,
         row_number() OVER (PARTITION BY fonte ORDER BY m5_ou_mais DESC, terremotos DESC) AS posicao,
         regiao,
         m5_ou_mais,
         terremotos,
         magnitude_max
  FROM sismos.gold.terremotos_por_regiao
)
SELECT *
FROM ranking
WHERE posicao <= 5
ORDER BY fonte, posicao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5 · Conferência: as três Gold somam o mesmo que a Silver
-- MAGIC
-- MAGIC Se uma consulta perder linha no caminho (um filtro a mais, um `JOIN` errado, uma região nula esquecida), a
-- MAGIC soma denuncia. Por fonte, quatro números têm que ser iguais:
-- MAGIC - quantos `earthquake` há na Silver;
-- MAGIC - a soma de `terremotos` na `terremotos_por_mes` (do `04_gold`);
-- MAGIC - a soma de `terremotos` na `terremotos_por_magnitude`;
-- MAGIC - a soma de `terremotos` na `terremotos_por_regiao`.
-- MAGIC
-- MAGIC Cada `WITH` calcula um desses números, e o `JOIN ... USING (fonte)` junta os quatro numa linha por fonte.
-- MAGIC Esperado: duas linhas, as duas com `bate = true`. A última coluna confere também que os percentuais da
-- MAGIC tabela de magnitude somam perto de 100 (a diferença de 0,01 é arredondamento).

-- COMMAND ----------

WITH silver AS (
  SELECT fonte, count(*) AS na_silver
  FROM sismos.silver.eventos
  WHERE tipo = 'earthquake'
  GROUP BY fonte
),
por_mes AS (
  SELECT fonte, sum(terremotos) AS gold_mes
  FROM sismos.gold.terremotos_por_mes
  GROUP BY fonte
),
por_magnitude AS (
  SELECT fonte, sum(terremotos) AS gold_magnitude, round(sum(pct_na_fonte), 2) AS soma_pct
  FROM sismos.gold.terremotos_por_magnitude
  GROUP BY fonte
),
por_regiao AS (
  SELECT fonte, sum(terremotos) AS gold_regiao
  FROM sismos.gold.terremotos_por_regiao
  GROUP BY fonte
)
SELECT fonte,
       na_silver,
       gold_mes,
       gold_magnitude,
       gold_regiao,
       na_silver = gold_mes AND na_silver = gold_magnitude AND na_silver = gold_regiao AS bate,
       soma_pct
FROM silver
JOIN por_mes       USING (fonte)
JOIN por_magnitude USING (fonte)
JOIN por_regiao    USING (fonte)
ORDER BY fonte;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Rodar de novo
-- MAGIC Rode o notebook inteiro outra vez: as tabelas são recriadas e os números não mudam. É a **idempotência** de
-- MAGIC novo, agora na Gold: o mesmo resultado, quantas vezes o notebook rodar. O `DESCRIBE HISTORY` mostra uma versão
-- MAGIC `CREATE OR REPLACE TABLE AS SELECT` por execução, e o Delta guarda as anteriores.

-- COMMAND ----------

DESCRIBE HISTORY sismos.gold.terremotos_por_regiao
