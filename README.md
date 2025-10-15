# Case Ambev - Final

Objetivo: ingerir dados da **Open Brewery DB**, organizar em camadas **Bronze → Silver → Gold** e gerar alguns agregados simples por tipo/local.  

## Como executar (local)

1. **Python 3.10+** e **Java** (para Spark) instalados.
2. Ambiente virtual:
   ```bash
   python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
   pip install -r requirements.txt
   ```
3. Variáveis mínimas:
   ```bash
   export BRONZE_PATH=./datalake/bronze
   export SILVER_PATH=./datalake/silver
   export GOLD_PATH=./datalake/gold
   ```
4. Rodar:
   ```bash
   python -m src.pipelines.main_pipeline
   ```
   (ou `./scripts/run_local.sh`)

## Orquestração

- **Azure Data Factory (ADF)**: recomendado para o case na stack Microsoft/Azure.  
- O código de negócio vive em `src/`; o ADF apenas chama o pipeline.

## Camadas

- **Bronze**: dados crus (reprocessáveis).
- **Silver**: limpeza/normalização, particionamento por país/estado.
- **Gold**: agregados leves (contagens/indicadores).

## Estrutura (resumo)

```
src/
  config/
  pipelines/
  utils/
orchestrators/
  adf/            # se aplicável ao seu deploy Azure
infrastructure/
  docker/         # Dockerfile de apoio
scripts/
  run_local.sh
```