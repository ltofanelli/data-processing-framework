"""PipelineConfig: parsing (section 3), derived values and validate() (section 8)."""

import pytest
from helpers import FILE, TABLE, params

from dpf import (
    ConfigIssue,
    ConfigValidationError,
    Defaults,
    DiscoveryStrategy,
    FileSourceConfig,
    MetadataColumns,
    PipelineConfig,
    TableSourceConfig,
    TargetConfig,
)

# -- from_dict -------------------------------------------------------------------------


def test_file_format_makes_a_file_source():
    # SRC-01
    config = PipelineConfig.from_dict(FILE)
    assert isinstance(config.source, FileSourceConfig)
    assert config.is_file_source
    assert config.source.source == "/raw/system_x/orders"
    assert config.source.file_format == "parquet"


def test_without_file_format_the_source_is_a_table():
    # SRC-01
    config = PipelineConfig.from_dict(TABLE)
    assert isinstance(config.source, TableSourceConfig)
    assert not config.is_file_source


def test_parameters_are_grouped_by_section():
    config = PipelineConfig.from_dict(
        params(
            TABLE,
            checkpoint_column="load_id",
            order_column="seq",
            select_columns=["id", "seq", "load_id"],
            data_types={"id": "int"},
            quarantine_table="silver.orders_quarantine",
            partition_by=["region"],
            run_id="run-1",
        )
    )
    assert config.source.checkpoint_column == "load_id"
    assert config.validity.modified_date == "updated_at"
    assert config.validity.order_column == "seq"
    assert config.conform.select_columns == ["id", "seq", "load_id"]
    assert config.dq.data_types == {"id": "int"}
    assert config.dq.quarantine_table == "silver.orders_quarantine"
    assert config.target.target == "silver.orders"
    assert config.target.write_mode == "upsert"
    assert config.target.partition_by == ["region"]
    assert config.run_id == "run-1"
    assert config.extra_params == {}


def test_defaults_of_section_3():
    file_config = PipelineConfig.from_dict(FILE)
    assert file_config.source.read_options == {}
    assert file_config.source.discovery == "incremental"
    assert file_config.source.chunk_size is None

    config = PipelineConfig.from_dict(TABLE)
    assert config.source.strategy == "checkpoint_column"
    assert config.source.latest_load_only is False
    assert config.validity.modified_date_source == "column"
    assert config.validity.modified_date_format == "yyyy-MM-dd HH:mm:ss.SSSSSS"
    assert config.target.scd2 is False
    assert config.target.merge_schema is True
    assert config.target.replace_period_source is None
    assert config.conform.rename_columns == {}
    assert config.dq.dq_rules == []
    assert config.run_id is None


def test_defaults_read_the_current_enum_values():
    # ENUM-02: an override made before the config is created is respected.
    Defaults.DATETIME_FORMAT = "dd/MM/yyyy"
    DiscoveryStrategy.INCREMENTAL = "by_mtime"
    config = PipelineConfig.from_dict(FILE)
    assert config.validity.modified_date_format == "dd/MM/yyyy"
    assert config.source.discovery == "by_mtime"


def test_none_counts_as_not_set():
    config = PipelineConfig.from_dict(
        params(TABLE, order_column=None, read_options=None, scd2=None, chunk_size=None)
    )
    assert config.validity.order_column is None
    assert config.target.scd2 is False
    assert config.extra_params == {}


def test_merge_key_string_becomes_a_list():
    assert PipelineConfig.from_dict(TABLE).target.merge_key == ["id"]
    config = PipelineConfig.from_dict(params(TABLE, merge_key=["id", "line"]))
    assert config.target.merge_key == ["id", "line"]


def test_rename_columns_list_of_pairs_becomes_one_dict():
    # CONF-02
    config = PipelineConfig.from_dict(
        params(TABLE, rename_columns=[{"CUST_CD": "customer_id"}, {"CUST_NM": "name"}])
    )
    assert config.conform.rename_columns == {"CUST_CD": "customer_id", "CUST_NM": "name"}
    assert list(config.conform.rename_columns) == ["CUST_CD", "CUST_NM"]


def test_rename_columns_single_dict_is_accepted():
    # CONF-02
    config = PipelineConfig.from_dict(params(TABLE, rename_columns={"CUST_CD": "customer_id"}))
    assert config.conform.rename_columns == {"CUST_CD": "customer_id"}


@pytest.mark.parametrize(
    "value",
    [
        [{"a": "b", "c": "d"}],
        [{}],
        [{"a": "b"}, {"a": "c"}],
        ["a"],
        "a",
    ],
)
def test_rename_columns_in_other_shapes_is_kept_for_validation(value):
    config = PipelineConfig.from_dict(params(TABLE, rename_columns=value))
    assert config.conform.rename_columns == value


def test_unknown_and_other_source_parameters_go_to_extra_params():
    config = PipelineConfig.from_dict(params(FILE, checkpoint_column="x", modifed_date="y"))
    assert config.extra_params == {"checkpoint_column": "x", "modifed_date": "y"}

    config = PipelineConfig.from_dict(params(TABLE, chunk_size=5, path_pattern="*.csv"))
    assert config.extra_params == {"chunk_size": 5, "path_pattern": "*.csv"}


def test_other_source_parameters_with_default_values_are_ignored():
    config = PipelineConfig.from_dict(
        params(FILE, latest_load_only=False, strategy="checkpoint_column", query=None)
    )
    assert config.extra_params == {}
    config = PipelineConfig.from_dict(params(TABLE, discovery="incremental", read_options={}))
    assert config.extra_params == {}


def test_other_source_defaults_follow_enum_overrides():
    DiscoveryStrategy.INCREMENTAL = "by_mtime"
    config = PipelineConfig.from_dict(params(TABLE, discovery="incremental"))
    assert config.extra_params == {"discovery": "incremental"}
    config = PipelineConfig.from_dict(params(TABLE, discovery="by_mtime"))
    assert config.extra_params == {}


def test_from_dict_does_not_change_the_input():
    given = params(TABLE, rename_columns=[{"a": "b"}])
    snapshot = {k: (list(v) if isinstance(v, list) else v) for k, v in given.items()}
    PipelineConfig.from_dict(given)
    assert given == snapshot


def test_from_dict_requires_a_mapping():
    with pytest.raises(TypeError):
        PipelineConfig.from_dict([("source", "a")])


# -- Derived values --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, True),
        ({"modified_date_source": "value", "modified_date": "2026-01-01"}, True),
        ({"modified_date": None}, False),
        ({"modified_date": None, "modified_date_source": "value"}, False),
    ],
)
def test_has_validity_in_a_table_source(changes, expected):
    # VAL-01
    assert PipelineConfig.from_dict(params(TABLE, **changes)).has_validity is expected


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, False),
        ({"modified_date_source": "file_mtime"}, True),
        ({"modified_date_source": "file_path", "modified_date_regex": r"(\d{8})"}, True),
        ({"modified_date": "dt_update"}, True),
    ],
)
def test_has_validity_in_a_file_source(changes, expected):
    # VAL-01
    assert PipelineConfig.from_dict(params(FILE, **changes)).has_validity is expected


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, "updated_at"),
        ({"checkpoint_column": "load_id"}, "load_id"),
        ({"modified_date_source": "value", "modified_date": "2026-01-01"}, None),
        ({"modified_date": None}, None),
    ],
)
def test_checkpoint_column_follows_ckp_02(changes, expected):
    assert PipelineConfig.from_dict(params(TABLE, **changes)).checkpoint_column == expected


def test_file_source_has_no_checkpoint_column():
    assert PipelineConfig.from_dict(params(FILE, modified_date="dt")).checkpoint_column is None


def test_replace_period_source_default_depends_on_the_source():
    # PER-01
    assert PipelineConfig.from_dict(FILE).replace_period_source == "path"
    assert PipelineConfig.from_dict(TABLE).replace_period_source == "column"
    config = PipelineConfig.from_dict(params(FILE, replace_period_source="value"))
    assert config.replace_period_source == "value"


def test_generated_metadata_of_a_file_append_without_validity():
    # META-01
    config = PipelineConfig.from_dict(FILE)
    assert config.generated_metadata_columns == [
        "_run_id",
        "_created_ts",
        "_source_file_path",
        "_source_file_modified_ts",
    ]


def test_generated_metadata_of_a_table_upsert():
    # META-01
    config = PipelineConfig.from_dict(TABLE)
    assert config.generated_metadata_columns == [
        "_run_id",
        "_created_ts",
        "_updated_ts",
        "_modified_date",
    ]


def test_generated_metadata_of_scd2_and_replace_where():
    # META-01
    scd2 = PipelineConfig.from_dict(params(TABLE, write_mode="overwrite", scd2=True))
    assert scd2.generated_metadata_columns == [
        "_run_id",
        "_created_ts",
        "_updated_ts",
        "_modified_date",
        "_valid_from",
        "_valid_to",
        "_is_current",
        "_version",
    ]
    replace = PipelineConfig.from_dict(params(FILE, write_mode="replace_where"))
    assert "_period" in replace.generated_metadata_columns
    assert "_updated_ts" not in replace.generated_metadata_columns


def test_generated_metadata_uses_overridden_names():
    # ENUM-02
    MetadataColumns.RUN_ID = "_bronze_run_id"
    config = PipelineConfig.from_dict(FILE)
    assert config.generated_metadata_columns[0] == "_bronze_run_id"


# -- validate --------------------------------------------------------------------------


def test_validate_accepts_a_valid_config():
    assert PipelineConfig.from_dict(TABLE).validate() is None


def test_validate_reports_every_issue_at_once():
    config = PipelineConfig.from_dict(
        params(TABLE, merge_key=None, hash_include=["a"], hash_exclude=["b"])
    )
    with pytest.raises(ConfigValidationError) as error:
        config.validate()
    assert error.value.rule_ids == ["CFG-03", "CFG-06"]
    assert "CFG-03: write_mode 'upsert' requires merge_key" in str(error.value)
    assert "CFG-06" in str(error.value)


def test_validate_includes_enum_issues():
    # ENUM-03 is checked together with the config (section 4).
    MetadataColumns.RUN_ID = "run id"
    with pytest.raises(ConfigValidationError) as error:
        PipelineConfig.from_dict(TABLE).validate()
    assert error.value.rule_ids == ["ENUM-03"]


def test_config_validation_error_is_a_value_error():
    error = ConfigValidationError([ConfigIssue("CFG-01", "target is required")])
    assert isinstance(error, ValueError)
    assert error.issues == [ConfigIssue("CFG-01", "target is required")]
    assert str(error.issues[0]) == "CFG-01: target is required"


def test_config_can_be_built_in_code():
    config = PipelineConfig(
        source=TableSourceConfig(source="bronze.orders", checkpoint_column="load_id"),
        target=TargetConfig(target="silver.orders", write_mode="append"),
    )
    assert config.find_issues() == []
