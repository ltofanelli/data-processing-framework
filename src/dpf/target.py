"""Access to the target table: the target is the state (PRI-02)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from dpf.errors import RunError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def is_path(name: str) -> bool:
    """A value with ``/`` is a path; without it, a table name (SRC-02)."""
    return "/" in name


def target_exists(spark: Any, target: str) -> bool:
    if is_path(target):
        from delta.tables import DeltaTable

        return bool(DeltaTable.isDeltaTable(spark, target))
    return bool(spark.catalog.tableExists(target))


def read_target(spark: Any, target: str) -> DataFrame:
    if is_path(target):
        return spark.read.format("delta").load(target)
    return spark.table(target)


def find_column(df: DataFrame, name: str) -> str | None:
    """The column's name in ``df``, compared case-insensitively, or ``None``."""
    key = name.casefold()
    return next((column for column in df.columns if column.casefold() == key), None)


def require_column(df: DataFrame, target: str, name: str) -> str:
    """ENUM-05: an existing target without a column the run reads is an error."""
    column = find_column(df, name)
    if column is None:
        raise RunError(
            "ENUM-05",
            f"target {target!r} exists but has no column {name!r}; it is not treated as empty",
        )
    return column


def max_timestamp(df: DataFrame, column: str) -> datetime | None:
    """Largest value of a timestamp column, as a timezone-aware instant."""
    from pyspark.sql import functions as F

    micros = df.select(F.max(F.col(column)).alias("m")).selectExpr("unix_micros(m)").first()[0]
    return None if micros is None else _EPOCH + timedelta(microseconds=micros)


def distinct_values(df: DataFrame, column: str) -> frozenset[Any]:
    return frozenset(row[0] for row in df.select(column).distinct().collect())
