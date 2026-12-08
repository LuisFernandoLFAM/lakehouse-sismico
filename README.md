# Lakehouse Sísmico

Pipeline de dados de ponta a ponta no **Databricks**: terremotos de 2025 vindos de APIs públicas (EUA e Europa), organizados na arquitetura medalhão (Bronze, Silver, Gold) e atualizados por um Job diário.

Projeto desenvolvido no curso [Lakehouse Sísmico](https://ckoliveiraa.github.io/lakehouse-sismico/index.html), trilha Engenheiro de Dados Pleno.

## Pergunta de negócio

Onde o chão treme, com que força, com que frequência e quanto a primeira estimativa erra.

## Arquitetura

```
APIs FDSN (USGS, EMSC)
   │  extração Python: fatias mensais conferidas com /count, retry em 429/5xx
   ▼
Landing (volume)     respostas GeoJSON intactas, um arquivo por mês e fonte
   │  Auto Loader: só arquivos novos, um checkpoint por tabela
   ▼
Bronze (Delta)       espelho fiel da API + colunas de auditoria
   │  PySpark: explode, tipagem, MERGE pela revisão mais recente
   ▼
Silver (Delta)       uma linha por evento, schema declarado
   │  SQL
   ▼
Gold (Delta)         tabelas prontas para consumo
```

Governança pelo Unity Catalog (permissões, linhagem, máscaras). Todo notebook pode ser reexecutado sem duplicar dados.

## Etapas

| Etapa | Pasta | O que entrega | Status |
|---|---|---|---|
| Desafio 2 · Bronze com duas fontes | [`desafio-2-bronze`](desafio-2-bronze/) | Extração e carga parametrizadas por fonte (USGS e EMSC), 29.323 e 79.516 eventos | Concluído |
| Desafio 3 · Gold: com que força e onde | [`desafio-3-gold`](desafio-3-gold/) | Terremotos por magnitude e por região, só em SQL, fontes lado a lado; leitura da lei de Gutenberg-Richter | Concluído |
| Desafio 4 · Governança e Job | `desafio-4-governanca` | Permissões, máscaras e Lakeflow Job com carga incremental | Em breve |
| Projeto final | `projeto-final` | Pipeline completo, consolidado | Em breve |

## Deploy (Databricks Asset Bundle)

O repositório é um bundle: [`databricks.yml`](databricks.yml) define os targets `dev` e `prod`, e [`resources/lakehouse_sismico.job.yml`](resources/lakehouse_sismico.job.yml) define o Job `pipeline_terremotos` (Bronze USGS e EMSC em paralelo, Silver uma fonte de cada vez, Gold no fim, em serverless).

```bash
databricks bundle validate -p lakehouse                      # confere a configuração
databricks bundle deploy   -p lakehouse                      # target dev: Job com prefixo [dev], schedule pausado
databricks bundle run pipeline_terremotos -p lakehouse       # roda uma vez (extrair = nao: lê a landing, sem chamar as APIs)
databricks bundle run pipeline_terremotos -p lakehouse --params extrair=sim   # baixa de novo das APIs
databricks bundle deploy -t prod -p lakehouse                # produção: schedule ativo, todo dia às 06:00 (America/Sao_Paulo)
```

## Tecnologias

Databricks (Free Edition, serverless) · Python · PySpark · SQL · Auto Loader · Delta Lake · Unity Catalog · Lakeflow Jobs · APIs REST (FDSN)

Dados: U.S. Geological Survey e European-Mediterranean Seismological Centre, de acesso público.
