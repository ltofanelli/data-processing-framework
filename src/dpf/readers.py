"""Readers: plan the batches of a run and read each one (spec section 8).

Spark is imported only when a reader runs, so the package can be imported
without it.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from functools import reduce
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote

from dpf.config import PipelineConfig
from dpf.discovery import FileBatch, list_source_files, plan_file_batches
from dpf.enums import DiscoveryStrategy, MetadataColumns, ReplacePeriodSource, WriteMode
from dpf.errors import RunError
from dpf.filesystem import FileSystemAdapter, HadoopFileSystemAdapter
from dpf.target import distinct_values, max_timestamp, read_target, require_column, target_exists

if TYPE_CHECKING:
    from datetime import datetime

    from pyspark.sql import DataFrame

#: Formats whose files are combined by Spark with ``mergeSchema`` (SCH-01).
MERGE_SCHEMA_FORMATS = ("parquet", "orc")
#: Formats read file by file and combined by column name (SCH-01).
FILE_BY_FILE_FORMATS = ("csv",)

_GLOB_CHARACTERS = "\\{}[]*?"


class Reader(ABC):
    """Plans the batches of a run and reads each one. Extensible (spec section 8)."""

    @abstractmethod
    def plan(self) -> list[Any]:
        """The batches, in the order they must be written; empty means no new data."""

    @abstractmethod
    def read(self, batch: Any) -> DataFrame:
        """The rows of one batch."""


class FileReader(Reader):
    """Reads a file source (SRC-01).

    ``warnings`` collects messages for the ``RunResult``, such as source columns
    overwritten by file metadata (CONF-05).
    """

    def __init__(
        self, spark: Any, config: PipelineConfig, fs: FileSystemAdapter | None = None
    ) -> None:
        self.spark = spark
        self.config = config
        self.fs = fs if fs is not None else HadoopFileSystemAdapter(spark)
        self.warnings: list[str] = []

    def plan(self) -> list[FileBatch]:
        """Reads the target state and runs file discovery (DISC-*, PER-04, PER-05)."""
        max_modified_ts, written_paths = self._target_state()
        files = list_source_files(self.fs, self.config)
        return plan_file_batches(
            files,
            self.config,
            max_modified_ts=max_modified_ts,
            written_paths=written_paths,
        )

    def read(self, batch: FileBatch) -> DataFrame:
        """Reads the files of a batch with one schema for all of them (SCH-01, SRC-04)."""
        file_format = self.config.source.file_format.lower()
        paths = [spark_read_path(file.path) for file in batch.files]
        if file_format in FILE_BY_FILE_FORMATS:
            return self._union_by_name(
                [self._with_file_columns(self._reader().load(path)) for path in paths],
                [file.path for file in batch.files],
            )
        return self._with_file_columns(self._reader().load(paths))

    def _reader(self) -> Any:
        file_format = self.config.source.file_format.lower()
        reader = self.spark.read.format(file_format)
        if file_format in MERGE_SCHEMA_FORMATS:
            reader = reader.option("mergeSchema", "true")
        # Set last, so the user's read_options win.
        return reader.options(**self.config.source.read_options)

    def _with_file_columns(self, df: DataFrame) -> DataFrame:
        """Adds the file path and modification time from ``_metadata`` (SRC-04)."""
        from pyspark.sql import functions as F

        columns = {
            MetadataColumns.SOURCE_FILE_PATH: F.col("_metadata.file_path"),
            MetadataColumns.SOURCE_FILE_MODIFIED_TS: F.col("_metadata.file_modification_time"),
        }
        existing = {column.casefold(): column for column in df.columns}
        for name in columns:
            if name.casefold() in existing:
                warning = (
                    f"source column {existing[name.casefold()]!r} overwritten by the "
                    f"metadata column {name!r} (CONF-05)"
                )
                if warning not in self.warnings:
                    self.warnings.append(warning)
                df = df.drop(existing[name.casefold()])
        return df.select("*", *(column.alias(name) for name, column in columns.items()))

    def _union_by_name(self, frames: list[DataFrame], paths: list[str]) -> DataFrame:
        """Combines per-file reads by column name; a type conflict fails (SCH-01)."""
        types: dict[str, tuple[str, str, Any]] = {}
        for df, path in zip(frames, paths, strict=True):
            for field in df.schema.fields:
                key = field.name.casefold()
                if key not in types:
                    types[key] = (field.name, path, field.dataType)
                elif types[key][2] != field.dataType:
                    name, first_path, first_type = types[key]
                    raise RunError(
                        "SCH-01",
                        f"column {name!r} is {first_type.simpleString()} in {first_path} "
                        f"and {field.dataType.simpleString()} in {path}",
                    )
        return reduce(lambda left, right: left.unionByName(right, allowMissingColumns=True), frames)

    def _target_state(self) -> tuple[datetime | None, frozenset[str] | None]:
        """What discovery needs from the target; ``None`` when it does not exist."""
        config = self.config
        if (
            config.target.write_mode == WriteMode.REPLACE_WHERE
            and config.replace_period_source == ReplacePeriodSource.VALUE
        ):
            return None, None  # PER-05: the checkpoint is ignored.
        target = config.target.target
        if not target_exists(self.spark, target):
            return None, None
        df = read_target(self.spark, target)
        if config.source.discovery == DiscoveryStrategy.FILE_COMPARE:
            column = require_column(df, target, MetadataColumns.SOURCE_FILE_PATH)
            return None, distinct_values(df, column) - {None}
        column = require_column(df, target, MetadataColumns.SOURCE_FILE_MODIFIED_TS)
        return max_timestamp(df, column), None


def spark_read_path(path: str) -> str:
    """The form of a ``FileInfo.path`` that Spark's readers accept for that exact file.

    Readers take decoded paths and expand glob characters, so a file named
    ``a[1].csv`` would read ``a1.csv``; those characters are escaped.
    """
    decoded = unquote(path)
    return "".join(f"\\{char}" if char in _GLOB_CHARACTERS else char for char in decoded)
