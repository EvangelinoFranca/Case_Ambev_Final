from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List


def _getenv(name: str, default: str) -> str:
    """Return the value from the environment falling back to ``default``."""

    value = os.getenv(name, default)
    return value if value != "" else default


@dataclass
class APISettings:
    """Connection details for the Open Brewery DB service."""

    base_url: str = field(
        default_factory=lambda: _getenv("BREWERY_API_URL", "https://api.openbrewerydb.org/v1/breweries")
    )
    timeout: int = int(_getenv("BREWERY_API_TIMEOUT", "30"))
    page_size: int = int(_getenv("BREWERY_API_PAGE_SIZE", "100"))
    max_retries: int = int(_getenv("BREWERY_API_MAX_RETRIES", "3"))
    retry_interval: float = float(_getenv("BREWERY_API_RETRY_INTERVAL", "1.5"))


@dataclass
class StorageSettings:
    """Logical paths for each medallion layer."""

    account_name: str = field(default_factory=lambda: _getenv("AZURE_STORAGE_ACCOUNT", "local"))
    container: str = field(default_factory=lambda: _getenv("AZURE_STORAGE_CONTAINER", "breweries"))
    bronze_path: str = field(default_factory=lambda: _getenv("BRONZE_PATH", "data/bronze/breweries"))
    silver_path: str = field(default_factory=lambda: _getenv("SILVER_PATH", "data/silver/breweries"))
    gold_path: str = field(default_factory=lambda: _getenv("GOLD_PATH", "data/gold/breweries"))
    checkpoint_path: str = field(default_factory=lambda: _getenv("CHECKPOINT_PATH", "data/checkpoints"))
    bronze_format: str = field(default_factory=lambda: _getenv("BRONZE_FORMAT", "json"))
    silver_format: str = field(default_factory=lambda: _getenv("SILVER_FORMAT", "parquet"))
    gold_format: str = field(default_factory=lambda: _getenv("GOLD_FORMAT", "parquet"))


@dataclass
class SparkSettings:
    """Spark configuration with a helper exposing the relevant flags."""

    app_name: str = field(default_factory=lambda: _getenv("SPARK_APP_NAME", "case-bees-pipeline"))
    log_level: str = field(default_factory=lambda: _getenv("SPARK_LOG_LEVEL", "WARN"))
    executor_memory: str = field(default_factory=lambda: _getenv("SPARK_EXECUTOR_MEMORY", "4g"))
    driver_memory: str = field(default_factory=lambda: _getenv("SPARK_DRIVER_MEMORY", "2g"))
    shuffle_partitions: int = int(_getenv("SPARK_SHUFFLE_PARTITIONS", "200"))

    def as_dict(self) -> Dict[str, str]:
        """Return the configuration ready to be consumed by Spark."""

        return {
            "spark.app.name": self.app_name,
            "spark.sql.shuffle.partitions": str(self.shuffle_partitions),
            "spark.executor.memory": self.executor_memory,
            "spark.driver.memory": self.driver_memory,
            "spark.sql.execution.arrow.pyspark.enabled": "true",
        }


@dataclass
class DataQualitySettings:
    """Thresholds used during validation of the curated datasets."""

    min_rows: int = int(_getenv("DQ_MIN_ROWS", "10"))
    max_null_ratio: float = float(_getenv("DQ_MAX_NULL_RATIO", "0.4"))
    max_duplicate_ratio: float = float(_getenv("DQ_MAX_DUPLICATE_RATIO", "0.1"))
    required_columns: List[str] = field(
        default_factory=lambda: [
            "id",
            "name",
            "brewery_type",
            "city",
            "state_province",
            "country",
        ]
    )


@dataclass
class PipelineConfig:
    """Group the individual settings classes used across the project."""

    environment: str
    api: APISettings
    storage: StorageSettings
    spark: SparkSettings
    data_quality: DataQualitySettings
    partition_columns: List[str]

    @classmethod
    def load(cls) -> "PipelineConfig":
        """Build the configuration using environment variables."""

        return cls(
            environment=_getenv("ENVIRONMENT", "development"),
            api=APISettings(),
            storage=StorageSettings(),
            spark=SparkSettings(),
            data_quality=DataQualitySettings(),
            partition_columns=["country", "state_province"],
        )


config = PipelineConfig.load()