"""HadoopFileSystemAdapter against a real Spark session (PRI-03, SRC-04, DISC-01)."""

import os
from datetime import UTC, datetime

import pytest

from dpf import HadoopFileSystemAdapter
from dpf.discovery import is_ignored

pytest.importorskip("pyspark")

FILES = [
    "a b.csv",
    "ação.csv",
    "p+q#r.csv",
    "sub dir/ç/x%y.csv",
    "2026-08/orders.csv",
    "_SUCCESS",
    ".hidden.csv",
    "_temporary/0/part.csv",
]


@pytest.fixture
def source(tmp_path):
    root = tmp_path / "landing zone"
    for index, relative in enumerate(FILES):
        file = root / relative
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text("id\n1\n" * (index + 1))
        # Millisecond precision, as the file systems Spark reads report it.
        seconds = int(datetime(2026, 8, 1, 10, 0, index, tzinfo=UTC).timestamp())
        os.utime(file, ns=(seconds * 10**9 + 123_000_000,) * 2)
    return root


@pytest.fixture
def fs(spark):
    return HadoopFileSystemAdapter(spark)


def test_lists_every_file_recursively(fs, source):
    files = {f.relative_path: f for f in fs.list_files(str(source))}
    assert set(files) == set(FILES)
    for index, relative in enumerate(FILES):
        file = files[relative]
        assert file.size == os.path.getsize(source / relative)
        assert file.modification_time == datetime(2026, 8, 1, 10, 0, index, 123_000, tzinfo=UTC)


def test_listing_matches_what_spark_reads(spark, fs, source):
    # SRC-04: path and time equal to Spark's _metadata, so discovery compares
    # them with the target. DISC-01: the files left after the ignore rule are
    # the ones Spark reads from the folder.
    listed = {
        (f.path, int(f.modification_time.timestamp() * 1_000_000))
        for f in fs.list_files(str(source))
        if not is_ignored(f.relative_path)
    }
    read = (
        spark.read.option("recursiveFileLookup", True)
        .csv(str(source), header=True)
        .selectExpr("_metadata.file_path", "unix_micros(_metadata.file_modification_time)")
        .distinct()
        .collect()
    )
    assert listed == {(row[0], row[1]) for row in read}
    assert len(listed) == 5


def test_paths_are_absolute_uris(fs, source):
    paths = {f.relative_path: f.path for f in fs.list_files(str(source))}
    assert paths["a b.csv"].endswith("/landing%20zone/a%20b.csv")
    assert paths["sub dir/ç/x%y.csv"].endswith("/sub%20dir/ç/x%25y.csv")


def test_listing_accepts_a_trailing_slash(fs, source):
    relative = {f.relative_path for f in fs.list_files(str(source) + "/")}
    assert relative == set(FILES)


def test_exists(fs, source):
    assert fs.exists(str(source))
    assert fs.exists(str(source / "a b.csv"))
    assert not fs.exists(str(source / "missing"))


def test_move_creates_the_destination_folders(fs, source):
    fs.move(str(source / "a b.csv"), str(source / "archive" / "2026" / "a b.csv"))
    assert not (source / "a b.csv").exists()
    assert (source / "archive" / "2026" / "a b.csv").exists()


def test_move_does_not_overwrite(fs, source):
    with pytest.raises(FileExistsError):
        fs.move(str(source / "a b.csv"), str(source / "ação.csv"))
    assert (source / "a b.csv").exists()
