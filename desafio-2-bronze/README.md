# Lakehouse Sísmico · Desafio 2: duas fontes, um pipeline

Pipeline de ingestão que leva os terremotos de 2025 de duas APIs públicas (EUA e Europa) até a camada Bronze de um lakehouse no **Databricks**, usando **o mesmo código** para as duas fontes.

Etapa 1 do projeto [Lakehouse Sísmico](../README.md). Desafio 2 do curso: "mesmo protocolo, outro sotaque".

## Resultado

| Fonte | API | Tabela Bronze | Arquivos na landing | Eventos (magnitude ≥ 2,5) |
|---|---|---|---|---|
| EUA | [USGS](https://earthquake.usgs.gov/fdsnws/event/1/) | `sismos.bronze.terremotos_raw` | 12 | 29.323 |
| Europa | [EMSC](https://www.seismicportal.eu/fdsnws/event/1/) | `sismos.bronze.emsc_raw` | 12 | 79.516 |

- Cada mês conferido: o número de eventos baixados é igual ao que o `/count` da API informa.
- Idempotente: rodar a carga de novo grava **0 linhas** e não cria versão nova na tabela Delta.

## Arquitetura

```
API FDSN (USGS ou EMSC)
   │  extração: 12 chamadas mensais, conferidas com /count, retry em 429/5xx
   ▼
Landing (volume)        /Volumes/sismos/bronze/landing/<fonte>/ano=2025/mes=MM.geojson
   │  carga: Auto Loader, availableNow, um checkpoint por tabela
   ▼
Bronze (Delta)          sismos.bronze.<fonte>_raw   (1 linha = 1 resposta mensal da API)
```

O que muda entre as fontes fica num dicionário de configuração (`FONTES`). As funções de extração e carga não sabem de qual fonte o dado vem. Uma nova fonte FDSN exige só uma entrada nova no dicionário.

## Diferenças de contrato entre as APIs

As duas APIs seguem o padrão FDSN, mas o contrato não é igual. Cada diferença abaixo foi testada nas duas APIs:

| Item | USGS (EUA) | EMSC (Europa) | Como o código lida |
|---|---|---|---|
| Formato | `format=geojson` | `format=json` (sem ele, o `/count` responde XML) | Formato na configuração da fonte |
| Resposta do `/count` | `count` e `maxAllowed` | só `count` | Usa o limite da API; se não vier, usa o da configuração |
| Limite por chamada | 20.000 | 20.000 | Uma chamada por mês |
| Erro acima do limite | 400 | 413 | Erro 4xx falha na hora, sem retry |
| `endtime` sem hora | exclusivo | inclui o dia inteiro | Janela sempre com `T00:00:00` (sem isso, o dia 1 entraria em dois meses) |
| Estabilidade | estável | 502 frequente | Retry com espera crescente (8 tentativas) e repescagem dos meses que falham |
| Horário e revisão | `time`, `updated` em ms | `time`, `lastupdate` em texto ISO | A Bronze guarda como veio; a Silver traduz |

## Por que a Europa tem 2,7 vezes mais eventos

| Faixa de magnitude | USGS | EMSC | EMSC / USGS |
|---|---|---|---|
| 2,5 a 2,9 | 6.462 | 24.449 | 3,78 |
| 3 a 3,9 | 4.556 | 37.327 | 8,19 |
| 4 a 4,9 | 16.175 | 15.555 | 0,96 |
| 5 ou mais | 2.130 | 2.185 | 1,03 |

A partir da magnitude 4, as duas fontes praticamente empatam. A diferença está nos terremotos pequenos, que só são registrados onde há sismógrafo perto. O EMSC agrega redes regionais de vários países; o USGS não cataloga a maioria dos eventos pequenos fora dos EUA. São catálogos com cobertura diferente, por isso as fontes não devem ser somadas.

## Decisões de engenharia

- **Landing antes da tabela:** a resposta da API é gravada byte a byte. A carga pode ser refeita sem chamar a API de novo.
- **Caminho determinístico:** o nome do arquivo depende só da janela pedida. Reexecutar sobrescreve, nunca duplica.
- **Gravar só o conferido:** se o total recebido for diferente do `/count`, o arquivo não é gravado.
- **Um checkpoint por tabela:** o caminho do checkpoint é derivado do nome da tabela. Duas fontes nunca dividem o mesmo checkpoint (o que causaria `LOCATION_OVERLAP` no Unity Catalog).
- **Pastas de entrada irmãs:** `landing/emsc/` fica ao lado de `landing/terremotos/`, nunca dentro, para que o Auto Loader de uma fonte não leia os arquivos da outra.
- **Bronze fiel:** nenhuma coluna renomeada, nenhum tipo convertido. Só as colunas de auditoria `_ingested_at` e `_source_file`.

## Notebooks

| Notebook | O que faz |
|---|---|
| [`desafio2_bronze_fontes.py`](notebooks/desafio2_bronze_fontes.py) | O pipeline: extração (API → landing) e carga (landing → Bronze), parametrizado por `fonte` (`usgs` ou `emsc`) |
| [`desafio2_provas.py`](notebooks/desafio2_provas.py) | Conferências: contagens lado a lado, comparação por magnitude e `DESCRIBE HISTORY` |
| [`desafio2_00_contrato_emsc.py`](notebooks/desafio2_00_contrato_emsc.py) | Exploração da API do EMSC: cada diferença de contrato testada ao vivo |

## Como rodar

1. No Databricks (o Free Edition funciona), importe os arquivos da pasta `notebooks/` (Workspace > Import > File).
2. Abra `desafio2_bronze_fontes` e clique em **Run all**. Os parâmetros padrão já carregam a Europa (`fonte = emsc`, `extrair = sim`).
3. Em **Show parameters**, mude `extrair` para `nao` e rode de novo: a carga deve gravar 0 linhas.
4. Rode `desafio2_provas` para ver as conferências.

## Tecnologias

Databricks (Free Edition, serverless) · Python · PySpark · Auto Loader · Delta Lake · Unity Catalog · APIs REST (FDSN)

Dados: U.S. Geological Survey e European-Mediterranean Seismological Centre, de acesso público.
