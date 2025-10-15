"""Bronze layer responsible for keeping the raw payloads."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from ..config.settings import PipelineConfig
from ..utils.api_client import APIResponse, BreweryAPIClient
from ..utils.spark_utils import create_spark_session, write_dataframe

LOGGER = logging.getLogger(__name__)


@dataclass
class BronzeMetrics:
    records_written: int
    api_calls: int
    batch_id: str


class BronzeLayerProcessor:
    """Take data from the API and land it untouched on the bronze area."""

    def __init__(self, config: PipelineConfig):
        self._config = config
        self._spark: Optional[SparkSession] = None
        self._schema = StructType(
            [
                StructField("id", StringType(), True),
                StructField("name", StringType(), True),
                StructField("brewery_type", StringType(), True),
                StructField("address_1", StringType(), True),
                StructField("address_2", StringType(), True),
                StructField("city", StringType(), True),
                StructField("state_province", StringType(), True),
                StructField("postal_code", StringType(), True),
                StructField("country", StringType(), True),
                StructField("longitude", StringType(), True),
                StructField("latitude", StringType(), True),
                StructField("phone", StringType(), True),
                StructField("website_url", StringType(), True),
                StructField("raw_payload", StringType(), True),
                StructField("_ingestion_timestamp", TimestampType(), False),
                StructField("_batch_id", StringType(), False),
                StructField("_source", StringType(), False),
            ]
        )

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            self._spark = create_spark_session(self._config.spark)
        return self._spark

    async def extract(self) -> List[APIResponse]:
        """Collect all pages from the API."""

        responses: List[APIResponse] = []
        async with BreweryAPIClient(self._config.api) as client:
            if not await client.health_check():
                raise RuntimeError("Open Brewery DB did not pass the health check")

            async for response in client.iter_pages():
                responses.append(response)
        LOGGER.info("downloaded %s pages", len(responses))
        return responses

    def transform(self, responses: List[APIResponse]) -> DataFrame:
        """Turn the API responses into a Spark DataFrame."""

        if not responses:
            return self.spark.createDataFrame([], schema=self._schema)

        batch_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        rows: List[Dict[str, Optional[str]]] = []

        for response in responses:
            for item in response.data:
                rows.append(
                    {
                        "id": str(item.get("id")),
                        "name": item.get("name"),
                        "brewery_type": item.get("brewery_type"),
                        "address_1": item.get("address_1"),
                        "address_2": item.get("address_2"),
                        "city": item.get("city"),
                        "state_province": item.get("state_province"),
                        "postal_code": item.get("postal_code"),
                        "country": item.get("country"),
                        "longitude": item.get("longitude"),
                        "latitude": item.get("latitude"),
                        "phone": item.get("phone"),
                        "website_url": item.get("website_url"),
                        "raw_payload": json.dumps(item, ensure_ascii=False),
                        "_ingestion_timestamp": response.timestamp,
                        "_batch_id": batch_id,
                        "_source": "open_brewery_db",
                    }
                )

        return self.spark.createDataFrame(rows, schema=self._schema)

    def load(self, df: DataFrame) -> BronzeMetrics:
        """Persist the raw dataset into the bronze path."""

        records = df.count()
        if records == 0:
            LOGGER.info("nothing to load into bronze")
            return BronzeMetrics(records_written=0, api_calls=0, batch_id="-")

        write_dataframe(
            df,
            self._config.storage.bronze_path,
            format=self._config.storage.bronze_format,
            mode="append",
            record_count=records,
        )

        batch_id = df.select("_batch_id").first()[0]
        return BronzeMetrics(records_written=records, api_calls=0, batch_id=batch_id)

    async def run(self) -> BronzeMetrics:
        responses = await self.extract()
        frame = self.transform(responses)
        stored = self.load(frame)
        return BronzeMetrics(
            records_written=stored.records_written,
            api_calls=len(responses),
            batch_id=stored.batch_id,
        )


async def run_bronze_pipeline(config: PipelineConfig) -> Dict[str, object]:
    processor = BronzeLayerProcessor(config)
    metrics = await processor.run()
    return {
        "records_processed": metrics.records_written,
        "api_calls": metrics.api_calls,
        "batch_id": metrics.batch_id,
    }