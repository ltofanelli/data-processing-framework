"""File discovery (DISC-*, PER-02, PER-04, PER-05), with an in-memory file system."""

import pytest
from helpers import FILE, FakeFileSystem, at, params

from dpf import Defaults, DiscoveryError, PipelineConfig
from dpf.discovery import (
    FileBatch,
    is_ignored,
    list_source_files,
    matches_pattern,
    plan_file_batches,
)

REPLACE = params(
    FILE,
    write_mode="replace_where",
    replace_period_regex=r"/(\d{4}-\d{2})/",
    replace_period_format="yyyy-MM",
)


def config(base=FILE, **changes):
    result = PipelineConfig.from_dict(params(base, **changes))
    result.validate()
    return result


def plan(fs, cfg, **state):
    return plan_file_batches(list_source_files(fs, cfg), cfg, **state)


def names(batches):
    return [[file.relative_path for file in batch.files] for batch in batches]


# DISC-01: ignored files and folders


@pytest.mark.parametrize(
    ("relative_path", "ignored"),
    [
        ("orders.parquet", False),
        ("2026/08/orders.parquet", False),
        ("_SUCCESS", True),
        (".orders.parquet.crc", True),
        ("2026/_orders.parquet", True),
        ("_temporary/0/part-0001.parquet", True),
        (".trash/orders.parquet", True),
        ("2026/_delta_log/0.json", True),
        ("orders.parquet._COPYING_", True),
        ("a_b/orders_1.parquet", False),
    ],
)
def test_hidden_files_and_folders_are_ignored(relative_path, ignored):
    assert is_ignored(relative_path) is ignored


def test_only_the_path_below_the_source_is_checked():
    # A source inside a folder starting with "_" is still listed.
    fs = FakeFileSystem(root="/_landing/orders")
    fs.add("a.parquet")
    cfg = config(source="/_landing/orders")
    assert names(plan(fs, cfg)) == [["a.parquet"]]


def test_ignored_prefixes_add_to_the_fixed_ones():
    assert not is_ignored("tmp_upload/a.parquet")
    Defaults.IGNORED_PREFIXES = ("tmp_",)
    assert is_ignored("tmp_upload/a.parquet")
    assert is_ignored("2026/tmp_a.parquet")
    assert is_ignored("_SUCCESS")
    assert not is_ignored("a.parquet")


def test_listing_skips_ignored_files():
    fs = FakeFileSystem()
    fs.add("a.parquet")
    fs.add("_SUCCESS")
    fs.add("_temporary/0/b.parquet")
    assert [f.relative_path for f in list_source_files(fs, config())] == ["a.parquet"]


# DISC-06: path_pattern


@pytest.mark.parametrize(
    ("pattern", "relative_path", "matches"),
    [
        ("**/*.parquet", "a.parquet", True),
        ("**/*.parquet", "2026/08/a.parquet", True),
        ("**/*.parquet", "a.csv", False),
        ("*.parquet", "a.parquet", True),
        ("*.parquet", "2026/a.parquet", False),
        ("sales_*.csv", "sales_2026-08.csv", True),
        ("sales_*.csv", "x/sales_2026-08.csv", False),
        ("sales_*.csv", "Sales_2026-08.csv", False),
        ("2026/**", "2026/08/a.parquet", True),
        ("2026/**", "2027/08/a.parquet", False),
        ("*/orders_?.csv", "2026/orders_1.csv", True),
        ("*/orders_?.csv", "2026/orders_10.csv", False),
        ("orders_[0-9].csv", "orders_7.csv", True),
        ("orders_[!0-9].csv", "orders_x.csv", True),
        ("orders_[!0-9].csv", "orders_7.csv", False),
        ("orders (1).csv", "orders (1).csv", True),
        ("orders.csv", "ordersXcsv", False),
    ],
)
def test_path_pattern_glob(pattern, relative_path, matches):
    assert matches_pattern(relative_path, pattern) is matches


def test_path_pattern_filters_before_discovery():
    # AC-31
    fs = FakeFileSystem()
    fs.add("2026/a.parquet", 1)
    fs.add("2026/b.csv", 2)
    fs.add("c.parquet", 3)
    cfg = config(path_pattern="**/*.parquet")
    assert names(plan(fs, cfg)) == [["2026/a.parquet", "c.parquet"]]


# DISC-11: missing source


def test_missing_source_fails_instead_of_no_new_data():
    fs = FakeFileSystem(root="/raw/other")
    with pytest.raises(DiscoveryError, match="DISC-11") as error:
        list_source_files(fs, config())
    assert error.value.rule_id == "DISC-11"


# DISC-02, DISC-04: incremental


def test_incremental_without_target_selects_every_file():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    fs.add("b.parquet", 2)
    assert names(plan(fs, config())) == [["a.parquet", "b.parquet"]]


def test_incremental_selects_files_newer_than_the_target():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    fs.add("b.parquet", 2)
    fs.add("c.parquet", 3)
    assert names(plan(fs, config(), max_modified_ts=at(2))) == [["c.parquet"]]


def test_incremental_tie_with_the_target_is_not_read():
    # AC-23, DISC-04: expected v1 behavior.
    fs = FakeFileSystem()
    fs.add("a.parquet", 2)
    fs.add("b.parquet", 2)
    assert plan(fs, config(), max_modified_ts=at(2)) == []


def test_incremental_requires_a_timezone_aware_target_time():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    with pytest.raises(ValueError, match="timezone-aware"):
        plan(fs, config(), max_modified_ts=at(0).replace(tzinfo=None))


# DISC-05: file_compare


def test_file_compare_selects_paths_not_written():
    fs = FakeFileSystem()
    a = fs.add("a.parquet", 5)
    fs.add("b.parquet", 1)
    cfg = config(discovery="file_compare")
    assert names(plan(fs, cfg, written_paths={a.path})) == [["b.parquet"]]


def test_file_compare_does_not_reread_a_rewritten_file():
    # AC-24
    fs = FakeFileSystem()
    a = fs.add("a.parquet", 1)
    fs.add("a.parquet", 9)
    cfg = config(discovery="file_compare")
    assert plan(fs, cfg, written_paths=[a.path]) == []


def test_file_compare_without_target_selects_every_file():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    cfg = config(discovery="file_compare")
    assert names(plan(fs, cfg)) == [["a.parquet"]]


def test_file_compare_ignores_the_target_time():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    cfg = config(discovery="file_compare")
    assert names(plan(fs, cfg, max_modified_ts=at(5), written_paths=[])) == [["a.parquet"]]


# DISC-03, DISC-07, DISC-08: order and batches


def test_files_are_sorted_by_modification_time_then_path():
    fs = FakeFileSystem()
    fs.add("c.parquet", 1)
    fs.add("b.parquet", 2)
    fs.add("a.parquet", 2)
    assert names(plan(fs, config())) == [["c.parquet", "a.parquet", "b.parquet"]]


def test_chunk_size_groups_files_in_order():
    fs = FakeFileSystem()
    for minute, name in enumerate("abcde"):
        fs.add(f"{name}.parquet", minute)
    batches = plan(fs, config(chunk_size=2))
    assert names(batches) == [
        ["a.parquet", "b.parquet"],
        ["c.parquet", "d.parquet"],
        ["e.parquet"],
    ]
    assert all(batch.periods == () for batch in batches)


def test_no_new_file_plans_no_batch():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    assert plan(fs, config(), max_modified_ts=at(1)) == []


def test_empty_source_plans_no_batch():
    assert plan(FakeFileSystem(), config()) == []


# DISC-09: overwrite


def test_overwrite_reads_every_file_when_one_is_new():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    fs.add("b.parquet", 3)
    fs.add("c.parquet", 2)
    cfg = config(write_mode="overwrite")
    assert names(plan(fs, cfg, max_modified_ts=at(2))) == [["a.parquet", "c.parquet", "b.parquet"]]


def test_overwrite_without_new_file_plans_no_batch():
    fs = FakeFileSystem()
    fs.add("a.parquet", 1)
    cfg = config(write_mode="overwrite")
    assert plan(fs, cfg, max_modified_ts=at(1)) == []


# PER-04: replace_where, period in the path


def test_whole_period_is_read_when_a_new_file_arrives():
    # AC-25: chunk_size counts periods, and files already written are read again.
    fs = FakeFileSystem()
    fs.add("2026-07/a.parquet", 1)
    fs.add("2026-08/a.parquet", 2)
    fs.add("2026-08/b.parquet", 3)
    fs.add("2026-08/c.parquet", 9)
    cfg = config(REPLACE, chunk_size=1)
    batches = plan(fs, cfg, max_modified_ts=at(3))
    assert batches == [
        FileBatch(tuple(fs.files[f"2026-08/{n}.parquet"] for n in "abc"), ("2026-08",))
    ]


def test_period_in_the_file_name():
    # AC-36
    fs = FakeFileSystem()
    fs.add("sales_2026-08_part1.csv", 1)
    fs.add("sales_2026-08_part2.csv", 5)
    cfg = config(REPLACE, replace_period_regex=r"sales_(\d{4}-\d{2})_")
    batches = plan(fs, cfg, max_modified_ts=at(1))
    assert names(batches) == [["sales_2026-08_part1.csv", "sales_2026-08_part2.csv"]]
    assert batches[0].periods == ("2026-08",)


def test_periods_follow_their_newest_file_and_are_never_split():
    fs = FakeFileSystem()
    fs.add("2026-06/a.parquet", 7)
    fs.add("2026-07/a.parquet", 5)
    fs.add("2026-07/b.parquet", 6)
    fs.add("2026-08/a.parquet", 4)
    cfg = config(REPLACE, chunk_size=2)
    batches = plan(fs, cfg)
    assert [batch.periods for batch in batches] == [("2026-08", "2026-07"), ("2026-06",)]
    assert names(batches) == [
        ["2026-08/a.parquet", "2026-07/a.parquet", "2026-07/b.parquet"],
        ["2026-06/a.parquet"],
    ]


def test_period_order_uses_files_already_written():
    # The newest file of a period may be one already written (file_compare).
    fs = FakeFileSystem()
    old = fs.add("2026-07/a.parquet", 9)
    fs.add("2026-07/b.parquet", 1)
    fs.add("2026-08/a.parquet", 5)
    cfg = config(REPLACE, discovery="file_compare")
    batches = plan(fs, cfg, written_paths=[old.path])
    assert batches[0].periods == ("2026-08", "2026-07")


def test_replace_where_without_new_file_plans_no_batch():
    fs = FakeFileSystem()
    fs.add("2026-08/a.parquet", 1)
    assert plan(fs, config(REPLACE), max_modified_ts=at(1)) == []


def test_file_without_period_fails_listing_the_files():
    # PER-02: a period replaced without some of its files would lose data.
    fs = FakeFileSystem()
    fs.add("2026-08/a.parquet", 1)
    no_period_1 = fs.add("misc/a.parquet", 2)
    no_period_2 = fs.add("b.parquet", 3)
    with pytest.raises(DiscoveryError, match="PER-02") as error:
        plan(fs, config(REPLACE))
    assert no_period_1.path in str(error.value)
    assert no_period_2.path in str(error.value)


def test_period_regex_without_capture_group_fails():
    fs = FakeFileSystem()
    fs.add("2026-08/a.parquet", 1)
    cfg = config(REPLACE, replace_period_regex=r"/\d{4}-\d{2}/")
    with pytest.raises(DiscoveryError, match="capture group"):
        plan(fs, cfg)


def test_period_regex_applies_to_the_path():
    # PER-02: the regex sees the same path as _source_file_path, including the source.
    fs = FakeFileSystem(root="/raw/2026-08")
    fs.add("a.parquet", 1)
    cfg = config(REPLACE, source="/raw/2026-08")
    assert plan(fs, cfg)[0].periods == ("2026-08",)


# PER-05: period given as a value


def test_period_value_reads_only_that_period_ignoring_the_checkpoint():
    # AC-26
    fs = FakeFileSystem()
    fs.add("202607/a.parquet", 1)
    fs.add("202608/b.parquet", 3)
    fs.add("202608/a.parquet", 2)
    cfg = config(
        REPLACE,
        replace_period_source="value",
        replace_period="202608",
        replace_period_regex=r"/(\d{6})/",
        replace_period_format="yyyyMM",
    )
    batches = plan(fs, cfg, max_modified_ts=at(9))
    assert names(batches) == [["202608/a.parquet", "202608/b.parquet"]]
    assert batches[0].periods == ("202608",)


def test_period_value_without_files_fails():
    fs = FakeFileSystem()
    fs.add("2026-07/a.parquet", 1)
    cfg = config(REPLACE, replace_period_source="value", replace_period="2026-08")
    with pytest.raises(DiscoveryError, match="PER-05"):
        plan(fs, cfg)
