"""ENUM-01 to ENUM-04."""

import enum

import pytest

from dpf.enums import (
    VALUE_CLASSES,
    Defaults,
    DiscoveryStrategy,
    DQAction,
    GateType,
    MetadataColumns,
    ModifiedDateSource,
    ReadStrategy,
    ReplacePeriodSource,
    WriteMode,
    find_enum_issues,
)


def test_metadata_column_defaults_match_the_spec():
    assert MetadataColumns.members() == {
        "RUN_ID": "_run_id",
        "CREATED_TS": "_created_ts",
        "UPDATED_TS": "_updated_ts",
        "MODIFIED_DATE": "_modified_date",
        "SOURCE_FILE_PATH": "_source_file_path",
        "SOURCE_FILE_MODIFIED_TS": "_source_file_modified_ts",
        "PERIOD": "_period",
        "VALID_FROM": "_valid_from",
        "VALID_TO": "_valid_to",
        "IS_CURRENT": "_is_current",
        "VERSION": "_version",
        "DQ_FAILED_RULES": "_dq_failed_rules",
    }


def test_default_values_match_the_spec():
    assert Defaults.members() == {
        "DATETIME_FORMAT": "yyyy-MM-dd HH:mm:ss.SSSSSS",
        "SCD2_FIRST_VALID_FROM": "1900-01-01",
        "SCD2_CURRENT_VALID_TO": "9999-12-31",
        "IGNORED_PREFIXES": (),
    }


@pytest.mark.parametrize(
    ("cls", "values"),
    [
        (WriteMode, ["append", "overwrite", "replace_where", "upsert"]),
        (ModifiedDateSource, ["column", "file_mtime", "file_path", "value"]),
        (DiscoveryStrategy, ["incremental", "file_compare"]),
        (ReadStrategy, ["checkpoint_column", "fixed_query", "custom_query"]),
        (ReplacePeriodSource, ["path", "value", "column"]),
        (DQAction, ["fail", "quarantine", "warn"]),
        (GateType, ["count", "percent"]),
    ],
)
def test_parameter_values_match_the_spec(cls, values):
    assert cls.values() == values


def test_value_classes_are_the_ones_listed_in_enum_01():
    assert {cls.__name__ for cls in VALUE_CLASSES} == {
        "WriteMode",
        "ModifiedDateSource",
        "DiscoveryStrategy",
        "ReadStrategy",
        "ReplacePeriodSource",
        "DQAction",
        "GateType",
    }


def test_classes_are_plain_classes_not_enum():
    # ENUM-02
    for cls in (MetadataColumns, Defaults, *VALUE_CLASSES):
        assert not issubclass(cls, enum.Enum)
    assert isinstance(MetadataColumns.RUN_ID, str)


def test_override_is_visible_in_members():
    # ENUM-02, ENUM-04
    MetadataColumns.RUN_ID = "_bronze_run_id"
    assert MetadataColumns.members()["RUN_ID"] == "_bronze_run_id"


def test_defaults_have_no_issues():
    assert find_enum_issues() == []


def test_scd2_defaults_accept_none():
    # SCD-03
    Defaults.SCD2_FIRST_VALID_FROM = None
    Defaults.SCD2_CURRENT_VALID_TO = None
    assert find_enum_issues() == []


@pytest.mark.parametrize("value", ["_run id", "_run,id", "_run(id)", "_run=id", "_run\tid"])
def test_metadata_name_with_invalid_character_is_rejected(value):
    # ENUM-03 applies the CONF-03 rule.
    MetadataColumns.RUN_ID = value
    issues = find_enum_issues()
    assert [i.rule_id for i in issues] == ["ENUM-03"]
    assert "MetadataColumns.RUN_ID" in issues[0].message


def test_metadata_names_colliding_case_insensitively_are_rejected():
    MetadataColumns.UPDATED_TS = "_CREATED_TS"
    issues = find_enum_issues()
    assert [i.rule_id for i in issues] == ["ENUM-03"]
    assert "MetadataColumns.UPDATED_TS" in issues[0].message
    assert "MetadataColumns.CREATED_TS" in issues[0].message


@pytest.mark.parametrize("value", ["", None, 1])
def test_metadata_name_must_be_a_non_empty_string(value):
    MetadataColumns.PERIOD = value
    assert [i.rule_id for i in find_enum_issues()] == ["ENUM-03"]


def test_parameter_values_colliding_are_rejected():
    WriteMode.APPEND = "UPSERT"
    assert [i.rule_id for i in find_enum_issues()] == ["ENUM-03"]


def test_parameter_value_with_invalid_character_is_rejected():
    WriteMode.REPLACE_WHERE = "replace where"
    assert [i.rule_id for i in find_enum_issues()] == ["ENUM-03"]


def test_overridden_valid_values_have_no_issues():
    MetadataColumns.RUN_ID = "_bronze_run_id"
    WriteMode.UPSERT = "merge"
    assert find_enum_issues() == []


@pytest.mark.parametrize(
    ("member", "value"),
    [("DATETIME_FORMAT", ""), ("DATETIME_FORMAT", None), ("SCD2_FIRST_VALID_FROM", "")],
)
def test_invalid_defaults_are_rejected(member, value):
    setattr(Defaults, member, value)
    assert [i.rule_id for i in find_enum_issues()] == ["ENUM-03"]


@pytest.mark.parametrize("value", [(), ["tmp_"], ("~", "backup_")])
def test_ignored_prefixes_accept_a_list_or_tuple_of_strings(value):
    # DISC-01
    Defaults.IGNORED_PREFIXES = value
    assert find_enum_issues() == []


@pytest.mark.parametrize("value", ["_", None, [""], ["_", 1], ["tmp/"]])
def test_invalid_ignored_prefixes_are_rejected(value):
    Defaults.IGNORED_PREFIXES = value
    issues = find_enum_issues()
    assert [i.rule_id for i in issues] == ["ENUM-03"]
    assert "Defaults.IGNORED_PREFIXES" in issues[0].message


def test_every_issue_is_reported():
    MetadataColumns.RUN_ID = "a b"
    MetadataColumns.VERSION = ""
    GateType.COUNT = "percent"
    assert len(find_enum_issues()) == 3
