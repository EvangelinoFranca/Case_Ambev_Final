"""Gold layer with a couple of pragmatic aggregations."""

from __future__ import annotations

from typing import Dict, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

from ..config.settings import PipelineConfig
from ..utils.spark_utils import create_spark_session, read_dataframe, write_dataframe

LOGGER = logging.getLogger(__name__)


class GoldLayerProcessor:
    """Create small analytical tables derived from the silver dataset."""

    def __init__(self, config: PipelineConfig):
        self._config = config
        self._spark: Optional[SparkSession] = None
        self._schema = StructType(
            [
                StructField("country_partition", StringType(), True),
                StructField("state_partition", StringType(), True),
                StructField("brewery_count", IntegerType(), False),
                StructField("unique_brewery_types", IntegerType(), False),
                StructField("avg_completeness", DoubleType(), True),
                StructField("aggregation_timestamp", TimestampType(), False),
            ]
        )

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            self._spark = create_spark_session(self._config.spark)
        return self._spark

    def extract(self) -> DataFrame:
        return read_dataframe(
            self.spark,
            self._config.storage.silver_path,
            format=self._config.storage.silver_format,
        )

    def transform(self, df: DataFrame) -> DataFrame:
        if df.count() == 0:
            return self.spark.createDataFrame([], schema=self._schema)

        summary = (
            df.groupBy("country_partition", "state_partition")
            .agg(
                F.count("brewery_id").alias("brewery_count"),
                F.countDistinct("brewery_type").alias("unique_brewery_types"),
                F.avg("completeness").alias("avg_completeness"),
            )
            .withColumn("aggregation_timestamp", F.current_timestamp())
        )

        columns = [field.name for field in self._schema]
        return summary.select(*columns)

    def load(self, df: DataFrame) -> Dict[str, object]:
        records = df.count()
        write_dataframe(
            df,
            self._config.storage.gold_path,
            format=self._config.storage.gold_format,
            mode="overwrite",
            partition_columns=["country_partition"],
            record_count=records,
        )
        return {"records_written": records}

    def run(self) -> Dict[str, object]:
        silver_df = self.extract()
        gold_df = self.transform(silver_df)
        return self.load(gold_df)


def run_gold_pipeline(config: PipelineConfig) -> Dict[str, object]:
    processor = GoldLayerProcessor(config)
    return processor.run()