# Lakehouse Sísmico · Desafio 3: com que força e onde

Duas tabelas da camada Gold, escritas só em SQL, que respondem a duas perguntas de negócio sobre os terremotos de 2025: **com que força** a Terra tremeu e **onde**. As duas mantêm as fontes (USGS e EMSC) lado a lado, nunca somadas.

Etapa 2 do projeto [Lakehouse Sísmico](../README.md). Desafio 3 do curso.

## Resultado

| Tabela | Grão (uma linha é...) | Colunas | Linhas |
|---|---|---|---|
| `sismos.gold.terremotos_por_magnitude` | um grau inteiro de magnitude, de uma fonte | terremotos, percentual do grau dentro da fonte | 14 |
| `sismos.gold.terremotos_por_regiao` | uma região, de uma fonte | terremotos, de magnitude 5 ou mais, magnitude máxima, profundidade média | uma por região encontrada |

Conferência: por fonte, as três tabelas Gold do projeto somam exatamente o mesmo número de terremotos da Silver.

| Fonte | Silver (`earthquake`) | Gold por mês | Gold por magnitude | Gold por região | Bate |
|---|---|---|---|---|---|
| EMSC | 79.401 | 79.401 | 79.401 | 79.401 | sim |
| USGS | 29.081 | 29.081 | 29.081 | 29.081 | sim |

## Com que força: a lei de Gutenberg-Richter

A lei diz que, a cada grau de magnitude a menos, existem uns 10 vezes mais terremotos. Dividindo cada grau pelo grau de cima (função de janela `lead`):

| Grau | USGS | USGS ÷ grau acima | EMSC | EMSC ÷ grau acima |
|---|---|---|---|---|
| 2 | 6.400 | 1,5 | 24.433 | 0,7 |
| 3 | 4.379 | **0,3** | 37.282 | **2,4** |
| 4 | 16.173 | 8,2 | 15.518 | 7,7 |
| 5 | 1.984 | 15,4 | 2.017 | 14,8 |
| 6 | 129 | 8,6 | 136 | 9,7 |
| 7 | 15 | 15,0 | 14 | 14,0 |
| 8 | 1 | | 1 | |

- **Do grau 7 ao 4, as duas fontes obedecem à lei** (de 8 a 15 vezes por grau). Terremoto grande, a rede global inteira registra.
- **No grau 3, o USGS quebra a lei** (0,3 vez: menos terremotos de grau 3 do que de grau 4). Fora dos EUA, ele não cataloga a maior parte dos eventos abaixo de magnitude 4.
- **O EMSC aguenta um grau a mais** (2,4 vezes no grau 3), graças às redes regionais da Europa e do Mediterrâneo.
- **O grau 2 fica fora da comparação:** os dados começam em 2,5, então ele só tem metade da faixa.

É a **magnitude de completude** de cada catálogo: abaixo dela, contar terremoto mede onde há sismógrafo, e não onde o chão treme (viés de detecção).

## Onde: extraindo a região de um texto livre

A Silver não tem uma coluna de região. Tem `lugar`, texto livre num formato diferente em cada fonte:

| Fonte | Exemplo de `lugar` |
|---|---|
| USGS | `132 km E of Tatsugō, Japan` · `2025 Kamchatka Peninsula, Russia Earthquake` · `south of the Fiji Islands` |
| EMSC | `MINDANAO, PHILIPPINES` · `NEW BRITAIN REGION, P.N.G.` · `OFF EAST COAST OF KAMCHATKA` |

No EMSC, 43% dos terremotos não têm vírgula no `lugar`; no USGS, 10%. A regra, em 5 etapas (um bloco `WITH` por etapa):

| Etapa | O que faz | Exemplo |
|---|---|---|
| 1 | Texto depois da última vírgula (`split` + `element_at(..., -1)`), sem espaços, em maiúsculas | `Tatsugō, Japan` → `JAPAN` |
| 2 | Tira o "EARTHQUAKE" dos terremotos com nome | `RUSSIA EARTHQUAKE` → `RUSSIA` |
| 3 | Expande abreviações do EMSC | `P.N.G.` → `PAPUA NEW GUINEA` |
| 4 | Tira palavras de direção do começo | `OFF EAST COAST OF KAMCHATKA` → `KAMCHATKA` |
| 5 | Tira o "REGION" do fim | `JAPAN REGION` → `JAPAN` |

### Top 5 regiões por terremotos de magnitude 5 ou mais

| Posição | USGS | M5+ | EMSC | M5+ |
|---|---|---|---|---|
| 1 | RUSSIA | 510 | KAMCHATKA | 359 |
| 2 | INDONESIA | 144 | KURIL ISLANDS | 146 |
| 3 | JAPAN | 135 | JAPAN | 138 |
| 4 | PAPUA NEW GUINEA | 123 | INDONESIA | 136 |
| 5 | PHILIPPINES | 91 | PAPUA NEW GUINEA | 101 |

### O que ficou imperfeito de propósito

A regra não traduz região sísmica em país: isso exigiria uma tabela com centenas de regiões Flinn-Engdahl. O efeito mais visível é Kamchatka. O USGS diz `RUSSIA` (510); o EMSC divide a mesma área em `KAMCHATKA` (359) e `KURIL ISLANDS` (146), que somam **505**. As duas fontes viram praticamente os mesmos terremotos grandes, só com nomes diferentes: o USGS usa geografia **política** e o EMSC usa geografia **sísmica**. O USGS também dá estados americanos no lugar do país (`ALASKA`). Dentro de cada fonte a contagem é consistente; entre fontes, comparar regiões exige cuidado.

## Decisões de engenharia

- **`CREATE OR REPLACE`, e não `MERGE`:** a Gold é pequena e derivada (dá para refazer da Silver em segundos). E a tabela nunca deixa de existir no meio da troca, diferente de `DROP` + `CREATE`.
- **Fonte no grão:** o mesmo terremoto grande está nas duas fontes. Somar contaria duas vezes.
- **Funções de janela:** `sum(...) OVER (PARTITION BY fonte)` para o percentual dentro da fonte, `lead` para comparar com o grau de cima e `row_number` para o top 5 de cada fonte.
- **`COMMENT` em cada tabela:** o aviso "não some as fontes" e as limitações da região ficam junto do dado, visíveis no Catalog Explorer.
- **Conferência no próprio notebook:** se uma consulta perder linha no caminho, a soma denuncia.

## Notebook

[`05_gold_desafio.sql`](notebooks/05_gold_desafio.sql): notebook Databricks só de SQL, com um markdown antes de cada código explicando o porquê.

Para rodar: importe no Databricks (Workspace > Import > File), depois do `03_silver` (as duas fontes) e do `04_gold`, e clique em **Run all**.
