from __future__ import annotations

from pathlib import Path
from typing import Dict, Iterable, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from ..config.settings import SparkSettings

_LOGGER = logging.getLogger(__name__)
_SESSION: Optional[SparkSession] = None


def create_spark_session(config: SparkSettings) -> SparkSession:
    """Create or reuse a Spark session configured for the pipelines."""

    global _SESSION
    if _SESSION is not None and _SESSION._jsc is not None:
        return _SESSION

    builder = SparkSession.builder.appName(config.app_name)
    for key, value in config.as_dict().items():
        if key != "spark.app.name":
            builder = builder.config(key, value)

    _SESSION = builder.getOrCreate()
    _SESSION.sparkContext.setLogLevel(config.log_level)
    return _SESSION


def stop_spark_session() -> None:
    """Close the cached Spark session if it exists."""

    global _SESSION
    if _SESSION is not None:
        _SESSION.stop()
        _SESSION = None


def ensure_checkpoint_dir(session: SparkSession, path: str) -> None:
    """Guarantee that the checkpoint directory exists before using it."""

    Path(path).mkdir(parents=True, exist_ok=True)
    session.sparkContext.setCheckpointDir(path)


def write_dataframe(
    df: DataFrame,
    path: str,
    *,
    format: str,
    mode: str = "overwrite",
    partition_columns: Optional[Iterable[str]] = None,
    options: Optional[Dict[str, str]] = None,
    record_count: Optional[int] = None,
) -> None:
    """Persist a DataFrame applying a couple of sensible defaults."""

    writer = df.write.format(format).mode(mode)
    if partition_columns:
        writer = writer.partitionBy(*partition_columns)
    if options:
        for key, value in options.items():
            writer = writer.option(key, value)

    if record_count is None:
        record_count = df.count()
    _LOGGER.info("writing %s rows to %s", record_count, path)
    writer.save(path)


def read_dataframe(
    session: SparkSession,
    path: str,
    *,
    format: str,
    options: Optional[Dict[str, str]] = None,
) -> DataFrame:
    """Read a DataFrame applying a light amount of configuration."""

    reader = session.read.format(format)
    if options:
        for key, value in options.items():
            reader = reader.option(key, value)

    df = reader.load(path)
    _LOGGER.info("loaded %s rows from %s", df.count(), path)
    return df


def clean_column_names(df: DataFrame) -> DataFrame:
    """Normalise column names keeping the logic close to the transformation code."""

    cleaned = df
    for column in df.columns:
        tidy = column.strip().lower().replace(" ", "_").replace("-", "_")
        while "__" in tidy:
            tidy = tidy.replace("__", "_")
        tidy = tidy.strip("_")
        if tidy != column:
            cleaned = cleaned.withColumnRenamed(column, tidy)
    return cleaned


def standardise_strings(df: DataFrame, columns: Iterable[str]) -> DataFrame:
    """Trim whitespace and turn empty strings into ``None`` for the given columns."""

    cleaned = df
    for column in columns:
        if column in cleaned.columns:
            cleaned = cleaned.withColumn(
                column,
                F.when(F.trim(F.col(column)) == "", F.lit(None)).otherwise(F.trim(F.col(column))),
            )
    return cleaned


def add_completeness_score(df: DataFrame, columns: Iterable[str], *, alias: str = "completeness") -> DataFrame:
    """Add a numeric score describing how many of the columns are populated."""

    checks: List = []
    for column in columns:
        if column in df.columns:
            checks.append(
                F.when(F.col(column).isNull() | (F.trim(F.col(column)) == ""), F.lit(0)).otherwise(F.lit(1))
            )

    if not checks:
        return df.withColumn(alias, F.lit(1.0))

    score = sum(checks) / len(checks)
    return df.withColumn(alias, score.cast("double"))


def hash_columns(df: DataFrame, columns: Iterable[str], *, alias: str = "record_hash") -> DataFrame:
    """Generate a deterministic hash used for change detection."""

    present = [F.coalesce(F.col(column).cast(StringType()), F.lit("")) for column in columns if column in df.columns]
    if not present:
        return df.withColumn(alias, F.lit(None))
    return df.withColumn(alias, F.sha2(F.concat_ws("|", *present), 256))