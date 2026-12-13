"""FileReader against a real Spark session (SCH-01, SRC-04, ENUM-05, DISC-*)."""

import os
import uuid
from datetime import UTC, datetime

import pytest

from dpf import DiscoveryError, MetadataColumns, PipelineConfig
from dpf.discovery import FileBatch
from dpf.errors import RunError
from dpf.readers import FileReader

pytest.importorskip("pyspark")
pytest.importorskip("delta")


def at(second: int) -> datetime:
    return datetime(2026, 8, 1, 10, 0, second, tzinfo=UTC)


@pytest.fixture
def source(tmp_path):
    root = tmp_path / "landing zone"
    root.mkdir()
    return root


@pytest.fixture
def target(tmp_path):
    return str(tmp_path / "target")


def write(root, relative, text, second=0):
    file = root / relative
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(text, encoding="utf-8")
    nanos = int(at(second).timestamp()) * 10**9
    os.utime(file, ns=(nanos, nanos))
    return file


def write_parquet(spark, root, relative, rows, schema, second=0):
    folder = root / f".tmp_{uuid.uuid4().hex}"
    spark.createDataFrame(rows, schema).coalesce(1).write.parquet(str(folder))
    part = next(folder.glob("part-*.parquet"))
    file = root / relative
    file.parent.mkdir(parents=True, exist_ok=True)
    part.rename(file)
    nanos = int(at(second).timestamp()) * 10**9
    os.utime(file, ns=(nanos, nanos))
    return file


def reader(spark, source, target, **params):
    config = PipelineConfig.from_dict(
        {
            "source": str(source),
            "file_format": "csv",
            "read_options": {"header": "true"},
            "target": target,
            "write_mode": "append",
            **params,
        }
    )
    config.validate()
    return FileReader(spark, config)


def read_all(file_reader):
    batches = file_reader.plan()
    assert len(batches) == 1
    return file_reader.read(batches[0])


def rows(df, *columns):
    return sorted(tuple(row) for row in df.select(*columns).collect())


def write_target(spark, target, entries):
    writer = spark.createDataFrame(
        list(entries),
        f"{MetadataColumns.SOURCE_FILE_PATH} string, "
        f"{MetadataColumns.SOURCE_FILE_MODIFIED_TS} timestamp",
    ).write.format("delta")
    if "/" in target:
        writer.save(target)
    else:
        writer.saveAsTable(target)


# SCH-01


def test_csv_files_are_combined_by_column_name(spark, source, target):
    write(source, "a.csv", "id,name\n1,a\n", 1)
    write(source, "b.csv", "name,id,extra\nb,2,x\n", 2)
    df = read_all(reader(spark, source, target))
    assert rows(df, "id", "name", "extra") == [("1", "a", None), ("2", "b", "x")]


def test_csv_type_conflict_fails(spark, source, target):
    write(source, "a.csv", "id,v\n1,10\n", 1)
    write(source, "b.csv", "id,v\n2,abc\n", 2)
    file_reader = reader(
        spark, source, target, read_options={"header": "true", "inferSchema": "true"}
    )
    with pytest.raises(RunError, match="SCH-01") as error:
        read_all(file_reader)
    assert "'v'" in str(error.value)


def test_parquet_files_are_read_with_the_merged_schema(spark, source, target):
    # AC-16 at the read: only one file has new_col; the others get null.
    write_parquet(spark, source, "a.parquet", [(1, 10)], "id int, v int", 1)
    write_parquet(spark, source, "b.parquet", [(2, 20, "x")], "id int, v int, new_col string", 2)
    df = read_all(reader(spark, source, target, file_format="parquet", read_options={}))
    assert rows(df, "id", "v", "new_col") == [(1, 10, None), (2, 20, "x")]


def test_parquet_type_conflict_fails(spark, source, target):
    write_parquet(spark, source, "a.parquet", [(1, 10)], "id int, v int", 1)
    write_parquet(spark, source, "b.parquet", [(2, "abc")], "id int, v string", 2)
    file_reader = reader(spark, source, target, file_format="parquet", read_options={})
    batch = file_reader.plan()[0]
    with pytest.raises(Exception, match="(?i)merg"):
        file_reader.read(batch).collect()


def test_read_options_override_merge_schema(spark, source, target):
    write_parquet(spark, source, "a.parquet", [(1,)], "id int", 1)
    write_parquet(spark, source, "b.parquet", [(2, "x")], "id int, new_col string", 2)
    file_reader = reader(
        spark, source, target, file_format="parquet", read_options={"mergeSchema": "false"}
    )
    df = read_all(file_reader)
    assert "new_col" not in df.columns
    assert df.count() == 2


def test_json_type_conflict_becomes_string(spark, source, target):
    write(source, "a.json", '{"id": 1, "v": 10}\n', 1)
    write(source, "b.json", '{"id": 2, "v": "abc"}\n', 2)
    df = read_all(reader(spark, source, target, file_format="json", read_options={}))
    assert dict(df.dtypes)["v"] == "string"
    assert rows(df, "id", "v") == [(1, "10"), (2, "abc")]


# SRC-04: file columns


def test_file_columns_come_from_metadata(spark, source, target):
    write(source, "sub dir/ação #1.csv", "id\n1\n", 5)
    file_reader = reader(spark, source, target)
    batch = file_reader.plan()[0]
    df = file_reader.read(batch)
    (file,) = batch.files
    # Collected timestamps are naive local times, so compare instants in microseconds.
    path, micros = df.selectExpr(
        MetadataColumns.SOURCE_FILE_PATH, f"unix_micros({MetadataColumns.SOURCE_FILE_MODIFIED_TS})"
    ).first()
    assert path == file.path
    assert micros == int(file.modification_time.timestamp()) * 1_000_000


def test_source_column_with_a_file_column_name_is_overwritten(spark, source, target):
    # CONF-05
    write(source, "a.csv", "id,_source_file_path\n1,old\n", 1)
    file_reader = reader(spark, source, target)
    df = read_all(file_reader)
    assert df.columns.count(MetadataColumns.SOURCE_FILE_PATH) == 1
    assert df.first()[MetadataColumns.SOURCE_FILE_PATH].endswith("/a.csv")
    assert any("CONF-05" in warning for warning in file_reader.warnings)


def test_file_columns_follow_enum_overrides(spark, source, target):
    # ENUM-02
    MetadataColumns.SOURCE_FILE_PATH = "_bronze_file_path"
    write(source, "a.csv", "id\n1\n", 1)
    df = read_all(reader(spark, source, target))
    assert "_bronze_file_path" in df.columns


@pytest.mark.parametrize(
    ("name", "decoy"),
    [("a[1].csv", "a1.csv"), ("b*.csv", "bb.csv"), ("c{x}.csv", "cx.csv"), ("d?.csv", "dd.csv")],
)
def test_file_names_with_glob_characters_are_read_literally(spark, source, target, name, decoy):
    # The decoy is what the name would match as a glob pattern.
    write(source, name, "id\nliteral\n", 1)
    write(source, decoy, "id\ndecoy\n", 2)
    file_reader = reader(spark, source, target)
    (file,) = [f for f in file_reader.plan()[0].files if f.relative_path == name]
    df = file_reader.read(FileBatch(files=(file,)))
    assert rows(df, "id") == [("literal",)]


# plan(): target state


def test_plan_without_target_selects_every_file(spark, source, target):
    write(source, "a.csv", "id\n1\n", 1)
    write(source, "b.csv", "id\n2\n", 2)
    batches = reader(spark, source, target).plan()
    assert [f.relative_path for f in batches[0].files] == ["a.csv", "b.csv"]


def test_plan_reads_the_largest_modification_time_from_the_target(spark, source, target):
    # DISC-02
    a = write(source, "a.csv", "id\n1\n", 1)
    write(source, "b.csv", "id\n2\n", 2)
    write_target(spark, target, [(f"file:{a}", at(1))])
    batches = reader(spark, source, target).plan()
    assert [f.relative_path for f in batches[0].files] == ["b.csv"]


def test_plan_without_new_files_is_empty(spark, source, target):
    write(source, "a.csv", "id\n1\n", 1)
    write_target(spark, target, [("file:/old.csv", at(1))])
    assert reader(spark, source, target).plan() == []


def test_plan_reads_the_written_paths_for_file_compare(spark, source, target):
    # DISC-05: the path written by a read is recognized in the next plan.
    write(source, "a b.csv", "id\n1\n", 9)
    write(source, "c.csv", "id\n2\n", 1)
    first = reader(spark, source, target, discovery="file_compare")
    df = first.read(first.plan()[0]).where("id = '1'")
    df.select(
        MetadataColumns.SOURCE_FILE_PATH, MetadataColumns.SOURCE_FILE_MODIFIED_TS
    ).write.format("delta").save(target)
    batches = reader(spark, source, target, discovery="file_compare").plan()
    assert [f.relative_path for f in batches[0].files] == ["c.csv"]


def test_target_by_name(spark, source):
    # SRC-02
    schema = f"s_{uuid.uuid4().hex[:8]}"
    spark.sql(f"CREATE SCHEMA {schema}")
    write(source, "a.csv", "id\n1\n", 1)
    write(source, "b.csv", "id\n2\n", 2)
    write_target(spark, f"{schema}.orders", [])
    spark.sql(f"INSERT INTO {schema}.orders VALUES ('file:/a.csv', TIMESTAMP'2026-08-01 10:00:01')")
    batches = reader(spark, source, f"{schema}.orders").plan()
    assert [f.relative_path for f in batches[0].files] == ["b.csv"]


def test_target_without_the_checkpoint_column_fails(spark, source, target):
    # ENUM-05, AC-22
    write(source, "a.csv", "id\n1\n", 1)
    spark.createDataFrame([(1,)], "id int").write.format("delta").save(target)
    with pytest.raises(RunError, match="ENUM-05"):
        reader(spark, source, target).plan()


def test_period_value_ignores_the_target(spark, source, target):
    # PER-05: the target is not read, so a target without the column does not matter.
    write(source, "2026-08/a.csv", "id\n1\n", 1)
    spark.createDataFrame([(1,)], "id int").write.format("delta").save(target)
    file_reader = reader(
        spark,
        source,
        target,
        write_mode="replace_where",
        replace_period_source="value",
        replace_period="2026-08",
        replace_period_regex=r"/(\d{4}-\d{2})/",
        replace_period_format="yyyy-MM",
    )
    assert len(file_reader.plan()[0].files) == 1


def test_missing_source_fails(spark, tmp_path, target):
    with pytest.raises(DiscoveryError, match="DISC-11"):
        reader(spark, tmp_path / "missing", target).plan()
