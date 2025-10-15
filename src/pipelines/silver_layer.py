"""Silver layer transformation: tidy up the bronze dataset."""

from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from ..config.settings import PipelineConfig
from ..utils.data_quality import DataQualityChecker
from ..utils.spark_utils import (
    add_completeness_score,
    clean_column_names,
    create_spark_session,
    hash_columns,
    read_dataframe,
    standardise_strings,
    write_dataframe,
)

LOGGER = logging.getLogger(__name__)


class SilverLayerProcessor:
    """Convert the raw payload into a curated representation."""

    def __init__(self, config: PipelineConfig):
        self._config = config
        self._spark: Optional[SparkSession] = None
        self._quality = DataQualityChecker(config.data_quality)
        self._schema = StructType(
            [
                StructField("brewery_id", StringType(), False),
                StructField("brewery_name", StringType(), False),
                StructField("brewery_type", StringType(), True),
                StructField("address_line_1", StringType(), True),
                StructField("city", StringType(), True),
                StructField("state_province", StringType(), True),
                StructField("postal_code", StringType(), True),
                StructField("country", StringType(), True),
                StructField("latitude", DoubleType(), True),
                StructField("longitude", DoubleType(), True),
                StructField("phone_number", StringType(), True),
                StructField("website_url", StringType(), True),
                StructField("completeness", DoubleType(), True),
                StructField("source_system", StringType(), False),
                StructField("ingestion_timestamp", TimestampType(), False),
                StructField("processing_timestamp", TimestampType(), False),
                StructField("batch_id", StringType(), False),
                StructField("record_hash", StringType(), True),
                StructField("country_partition", StringType(), True),
                StructField("state_partition", StringType(), True),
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
            self._config.storage.bronze_path,
            format=self._config.storage.bronze_format,
        )

    def transform(self, df: DataFrame) -> DataFrame:
        if df.count() == 0:
            return self.spark.createDataFrame([], schema=self._schema)

        df = clean_column_names(df)
        df = df.withColumnRenamed("id", "brewery_id").withColumnRenamed("name", "brewery_name")

        df = standardise_strings(
            df,
            [
                "brewery_name",
                "brewery_type",
                "address_1",
                "city",
                "state_province",
                "postal_code",
                "country",
                "phone",
            ],
        )

        df = df.withColumn("latitude", F.col("latitude").cast(DoubleType()))
        df = df.withColumn("longitude", F.col("longitude").cast(DoubleType()))

        df = df.withColumn("address_line_1", F.col("address_1"))
        df = df.withColumn("phone_number", F.col("phone"))
        df = df.drop("address_1", "phone")

        df = add_completeness_score(
            df,
            [
                "brewery_name",
                "city",
                "country",
                "state_province",
            ],
            alias="completeness",
        )

        df = hash_columns(
            df,
            [
                "brewery_id",
                "brewery_name",
                "brewery_type",
                "city",
                "state_province",
                "country",
            ],
        )

        df = df.withColumn("processing_timestamp", F.current_timestamp())
        df = df.withColumn("source_system", F.lit("open_brewery_db"))
        df = df.withColumn("country_partition", F.coalesce(F.col("country"), F.lit("unknown")))
        df = df.withColumn("state_partition", F.coalesce(F.col("state_province"), F.lit("unknown")))
        df = df.withColumnRenamed("_ingestion_timestamp", "ingestion_timestamp")
        df = df.withColumnRenamed("_batch_id", "batch_id")

        columns = [field.name for field in self._schema]
        df = df.select(*columns)
        return df

    def validate(self, df: DataFrame) -> Tuple[List[str], float]:
        report = self._quality.evaluate(
            df,
            layer="silver",
            required_columns=["brewery_id", "brewery_name", "city", "country"],
        )
        issues = [issue.message for issue in report.issues]
        LOGGER.info("silver data quality score: %.2f", report.score)
        return issues, report.score

    def load(self, df: DataFrame) -> Dict[str, object]:
        records = df.count()
        write_dataframe(
            df,
            self._config.storage.silver_path,
            format=self._config.storage.silver_format,
            mode="overwrite",
            partition_columns=["country_partition", "state_partition"],
            record_count=records,
        )
        return {"records_written": records}

    def run(self) -> Dict[str, object]:
        bronze_df = self.extract()
        silver_df = self.transform(bronze_df)
        issues, score = self.validate(silver_df)
        metrics = self.load(silver_df)
        metrics["data_quality_score"] = score
        metrics["issues"] = issues
        return metrics


def run_silver_pipeline(config: PipelineConfig) -> Dict[str, object]:
    processor = SilverLayerProcessor(config)
    return processor.run()