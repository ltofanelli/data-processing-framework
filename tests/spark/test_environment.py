"""Spark and Delta features the framework relies on, checked on every supported version.

These tests do not exercise framework code: they fail early when a Spark or Delta
version changes a behavior the implementation depends on.
"""

import datetime as dt
import os
import uuid

import pytest

pyspark = pytest.importorskip("pyspark")
delta = pytest.importorskip("delta")


def _unique(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def test_delta_round_trip_by_path(spark, tmp_path):
    # SRC-02: a value with "/" is a path.
    path = str(tmp_path / "orders")
    spark.createDataFrame([(1, "a"), (2, "b")], "id int, name string").write.format("delta").save(
        path
    )
    rows = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r.id, r.name) for r in rows] == [(1, "a"), (2, "b")]


def test_delta_table_by_name_in_a_new_schema(spark):
    # SRC-02, SRC-03: a name is schema.table, and the schema is created when missing.
    schema = _unique("silver")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    spark.createDataFrame([(1,)], "id int").write.format("delta").saveAsTable(f"{schema}.orders")
    assert spark.table(f"{schema}.orders").count() == 1


def test_file_metadata_column_has_path_and_modification_time(spark, tmp_path):
    # SRC-04: each row's file path and modification time come from _metadata.
    folder = tmp_path / "raw"
    spark.createDataFrame([(1,)], "id int").write.parquet(str(folder))
    row = (
        spark.read.parquet(str(folder))
        .select("_metadata.file_path", "_metadata.file_modification_time")
        .first()
    )
    assert row.file_path.endswith(".parquet")
    assert isinstance(row.file_modification_time, dt.datetime)
    data_files = [f for f in os.listdir(folder) if f.endswith(".parquet")]
    assert os.path.basename(row.file_path) in data_files


def test_replace_where_replaces_only_the_matching_period(spark, tmp_path):
    # WRT-04: replaceWhere on _period.
    path = str(tmp_path / "sales")
    schema = "id int, _period string"
    spark.createDataFrame([(1, "2026-07"), (2, "2026-08")], schema).write.format("delta").save(path)
    (
        spark.createDataFrame([(3, "2026-08")], schema)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", "_period = '2026-08'")
        .save(path)
    )
    rows = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r.id, r._period) for r in rows] == [(1, "2026-07"), (3, "2026-08")]


def test_merge_updates_and_inserts_in_one_commit(spark, tmp_path):
    # WRT-01, WRT-05: MERGE by key, in a single commit.
    from delta.tables import DeltaTable

    path = str(tmp_path / "customers")
    schema = "id int, name string"
    spark.createDataFrame([(1, "old")], schema).write.format("delta").save(path)
    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(spark.createDataFrame([(1, "new"), (2, "added")], schema).alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    rows = spark.read.format("delta").load(path).orderBy("id").collect()
    assert [(r.id, r.name) for r in rows] == [(1, "new"), (2, "added")]
    assert target.history().count() == 2


def test_merge_schema_adds_a_new_column(spark, tmp_path):
    # SCH-02: with merge_schema, a new column is added to the target.
    path = str(tmp_path / "events")
    spark.createDataFrame([(1,)], "id int").write.format("delta").save(path)
    (
        spark.createDataFrame([(2, "x")], "id int, new_col string")
        .write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(path)
    )
    df = spark.read.format("delta").load(path)
    assert "new_col" in df.columns
    assert df.filter("new_col IS NULL").count() == 1
