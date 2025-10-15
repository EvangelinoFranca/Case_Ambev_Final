"""Orchestrator responsible for running the three medallion layers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Optional

from ..config.settings import PipelineConfig
from .bronze_layer import run_bronze_pipeline
from .gold_layer import run_gold_pipeline
from .silver_layer import run_silver_pipeline

LOGGER = logging.getLogger(__name__)


@dataclass
class PipelineSummary:
    bronze: Dict[str, object]
    silver: Dict[str, object]
    gold: Dict[str, object]
    started_at: datetime
    finished_at: datetime

    @property
    def duration_seconds(self) -> float:
        return (self.finished_at - self.started_at).total_seconds()


class PipelineOrchestrator:
    """Very small coordinator that executes the layers sequentially."""

    def __init__(self, config: PipelineConfig):
        self._config = config

    async def run(self) -> PipelineSummary:
        start = datetime.now()
        LOGGER.info("starting pipeline execution")

        bronze_metrics = await run_bronze_pipeline(self._config)
        silver_metrics = run_silver_pipeline(self._config)
        gold_metrics = run_gold_pipeline(self._config)

        end = datetime.now()
        LOGGER.info(
            "pipeline finished in %.1fs (bronze=%s, silver=%s, gold=%s)",
            (end - start).total_seconds(),
            bronze_metrics.get("records_processed"),
            silver_metrics.get("records_written"),
            gold_metrics.get("records_written"),
        )

        return PipelineSummary(
            bronze=bronze_metrics,
            silver=silver_metrics,
            gold=gold_metrics,
            started_at=start,
            finished_at=end,
        )


def run_pipeline(config: Optional[PipelineConfig] = None) -> PipelineSummary:
    cfg = config or PipelineConfig.load()
    orchestrator = PipelineOrchestrator(cfg)
    return asyncio.run(orchestrator.run())