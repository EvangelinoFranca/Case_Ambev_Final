"""Minimal data quality helpers used across the medallion layers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ..config.settings import DataQualitySettings

LOGGER = logging.getLogger(__name__)


@dataclass
class DataQualityIssue:
    """Describe an individual problem found while inspecting the data."""

    message: str
    severity: str
    column: Optional[str] = None
    details: Dict[str, str] = field(default_factory=dict)


@dataclass
class DataQualityReport:
    """Collect the issues for a specific layer."""

    layer: str
    total_rows: int
    issues: List[DataQualityIssue]

    @property
    def passed(self) -> bool:
        return all(issue.severity != "error" for issue in self.issues)

    @property
    def score(self) -> float:
        if not self.issues:
            return 1.0
        penalties = 0.0
        for issue in self.issues:
            penalties += 0.3 if issue.severity == "error" else 0.1
        return max(0.0, 1.0 - penalties)


class DataQualityChecker:
    """Run a few pragmatic validations that keep the datasets sane."""

    def __init__(self, settings: DataQualitySettings):
        self._settings = settings

    def evaluate(self, df: DataFrame, *, layer: str, required_columns: Optional[Iterable[str]] = None) -> DataQualityReport:
        required = list(required_columns or self._settings.required_columns)
        issues: List[DataQualityIssue] = []

        row_count = df.count()
        LOGGER.info("checking data quality for %s (%s rows)", layer, row_count)

        if row_count < self._settings.min_rows:
            issues.append(
                DataQualityIssue(
                    message=f"dataset contains only {row_count} rows",
                    severity="error",
                )
            )

        existing_columns = set(df.columns)
        missing = [column for column in required if column not in existing_columns]
        if missing:
            issues.append(
                DataQualityIssue(
                    message="missing required columns",
                    severity="error",
                    details={"columns": ", ".join(sorted(missing))},
                )
            )
        else:
            issues.extend(self._null_ratio_issues(df, required, row_count))
            issues.extend(self._duplicate_issues(df, required, row_count))

        return DataQualityReport(layer=layer, total_rows=row_count, issues=issues)

    def _null_ratio_issues(self, df: DataFrame, columns: List[str], row_count: int) -> List[DataQualityIssue]:
        issues: List[DataQualityIssue] = []
        if row_count == 0:
            return issues
        for column in columns:
            null_count = df.filter(F.col(column).isNull() | (F.trim(F.col(column)) == "")).count()
            ratio = null_count / row_count
            if ratio > self._settings.max_null_ratio:
                issues.append(
                    DataQualityIssue(
                        message=f"column '{column}' contains {ratio:.1%} missing values",
                        severity="warning" if ratio < 0.9 else "error",
                        column=column,
                    )
                )
        return issues

    def _duplicate_issues(self, df: DataFrame, columns: List[str], row_count: int) -> List[DataQualityIssue]:
        if row_count == 0:
            return []
        unique_rows = df.select(*(F.col(column) for column in columns)).dropDuplicates().count()
        duplicate_ratio = 1 - (unique_rows / row_count)
        if duplicate_ratio > self._settings.max_duplicate_ratio:
            return [
                DataQualityIssue(
                    message=f"duplicate ratio is {duplicate_ratio:.1%}",
                    severity="warning" if duplicate_ratio < 0.5 else "error",
                )
            ]
        return []