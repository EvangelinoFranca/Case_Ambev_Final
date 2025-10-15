#!/usr/bin/env bash
# uso rápido: ./scripts/run_local.sh
set -e

export BRONZE_PATH=${BRONZE_PATH:-./datalake/bronze}
export SILVER_PATH=${SILVER_PATH:-./datalake/silver}
export GOLD_PATH=${GOLD_PATH:-./datalake/gold}

python -m src.pipelines.main_pipeline
