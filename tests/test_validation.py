"""Configuration validation, one group of cases per rule (spec section 6).

Each case starts from a valid base (``TABLE`` or ``FILE``), applies changes and
checks the exact list of rules reported, so a case also proves that no other rule
fires by mistake.
"""

import pytest
from helpers import DROP, FILE, TABLE, params, rule_ids

from dpf import MetadataColumns, PipelineConfig, WriteMode

UPSERT_FILE = {**FILE, "write_mode": "upsert", "merge_key": "id", "modified_date": "dt_update"}
REPLACE_FILE = {
    **FILE,
    "write_mode": "replace_where",
    "replace_period_regex": r"/(\d{4}-\d{2})/",
    "replace_period_format": "yyyy-MM",
}
APPEND_TABLE = params(TABLE, write_mode="append", merge_key=DROP)


def case(base, expected, **changes):
    return base, changes, expected


CASES = {
    "bases": [
        case(TABLE, []),
        case(FILE, []),
        case(UPSERT_FILE, []),
        case(REPLACE_FILE, []),
    ],
    "CFG-01": [
        case(TABLE, ["CFG-01"], target=DROP),
        case(TABLE, ["CFG-01"], write_mode=DROP),
        case(TABLE, ["CFG-01"], source=DROP),
        case(FILE, ["CFG-01"], source=DROP),
        case(TABLE, ["CFG-01", "CFG-01", "CFG-01"], source=DROP, target=DROP, write_mode=DROP),
        case(TABLE, [], source=DROP, strategy="fixed_query", query="SELECT 1"),
        case(TABLE, [], source=DROP, strategy="custom_query", query="SELECT 1"),
    ],
    "CFG-02": [
        case(TABLE, ["CFG-02"], modified_date=DROP),
        case(TABLE, ["CFG-02"], modified_date=DROP, modified_date_source="value"),
        case(TABLE, [], modified_date_source="value", modified_date="2026-01-01"),
        case(UPSERT_FILE, ["CFG-02"], modified_date=DROP),
        case(UPSERT_FILE, [], modified_date=DROP, modified_date_source="file_mtime"),
        case(
            UPSERT_FILE,
            [],
            modified_date=DROP,
            modified_date_source="file_path",
            modified_date_regex=r"_(\d{8})\.",
        ),
        case(FILE, []),  # Without merge_key, validity is optional.
    ],
    "CFG-03": [
        case(TABLE, ["CFG-03"], merge_key=DROP),
        case(TABLE, [], merge_key=["id", "line"]),
    ],
    "CFG-04": [
        case(TABLE, ["CFG-04"], write_mode="append", scd2=True),
        case(TABLE, ["CFG-04"], write_mode="replace_where", replace_period="ym", scd2=True),
        case(TABLE, [], scd2=True),
        case(TABLE, [], write_mode="overwrite", scd2=True),
        case(TABLE, [], write_mode="append", scd2=False),
    ],
    "CFG-05": [
        case(TABLE, ["CFG-05"], write_mode="overwrite", merge_key=DROP, order_column="seq"),
        case(TABLE, [], order_column="seq"),
    ],
    "CFG-06": [
        case(TABLE, ["CFG-06"], hash_include=["a"], hash_exclude=["b"]),
        case(TABLE, [], hash_include=["a"]),
        case(TABLE, [], hash_exclude=["b"]),
    ],
    "CFG-07": [
        case(TABLE, ["CFG-07"], select_columns=["id"], drop_columns=["x"]),
        case(TABLE, [], select_columns=["id"]),
        case(TABLE, [], drop_columns=["x"]),
    ],
    "CFG-08": [
        case(FILE, ["CFG-08"], modified_date_source="file_path"),
        case(FILE, [], modified_date_source="file_path", modified_date_regex=r"_(\d{8})\."),
    ],
    "CFG-09": [
        case(TABLE, ["CFG-09"], modified_date_regex=r"(\d{8})"),
        case(FILE, ["CFG-09"], modified_date_source="file_mtime", modified_date_regex=r"(\d+)"),
    ],
    "CFG-10": [
        case(TABLE, ["CFG-10"], modified_date=DROP, modified_date_source="file_mtime"),
        case(
            TABLE,
            ["CFG-10"],
            modified_date=DROP,
            modified_date_source="file_path",
            modified_date_regex=r"(\d{8})",
        ),
    ],
    "CFG-11": [
        case(FILE, ["CFG-11"], checkpoint_column="load_id"),
        case(FILE, ["CFG-11"], latest_load_only=True),
        case(FILE, ["CFG-11", "CFG-11"], checkpoint_column="load_id", latest_load_only=True),
        # The default value of a table parameter is accepted in a file source.
        case(FILE, [], latest_load_only=False),
        case(FILE, ["CFG-11"], latest_load_only=0),
    ],
    "CFG-12": [
        case(APPEND_TABLE, ["CFG-12"], modified_date=DROP),
        case(APPEND_TABLE, ["CFG-12"], modified_date_source="value", modified_date="2026-01-01"),
        case(APPEND_TABLE, ["CFG-12"], modified_date=DROP, strategy="fixed_query", query="Q"),
        case(APPEND_TABLE, []),
        case(APPEND_TABLE, [], modified_date=DROP, checkpoint_column="load_id"),
        case(APPEND_TABLE, [], modified_date=DROP, strategy="custom_query", query="Q"),
        case(FILE, []),  # File append: discovery decides what is new.
    ],
    "CFG-13": [
        case(
            TABLE,
            ["CFG-13"],
            write_mode="overwrite",
            merge_key=DROP,
            modified_date=DROP,
            latest_load_only=True,
        ),
        case(
            TABLE,
            [],
            write_mode="overwrite",
            merge_key=DROP,
            modified_date=DROP,
            checkpoint_column="load_ts",
            latest_load_only=True,
        ),
        case(TABLE, [], latest_load_only=True),  # The modified_date column is the checkpoint.
    ],
    "CFG-14": [
        case(TABLE, ["CFG-14"], checkpoint_column="_created_ts"),
        case(TABLE, ["CFG-14"], checkpoint_column="_run_id"),
        case(TABLE, ["CFG-14"], checkpoint_column="_updated_ts"),
        case(TABLE, ["CFG-14"], checkpoint_column="_modified_date"),
        case(TABLE, ["CFG-14"], checkpoint_column="_CREATED_TS"),
        case(TABLE, ["CFG-14"], scd2=True, checkpoint_column="_valid_from"),
        # Not generated in this run, so it can be used (CONF-05).
        case(APPEND_TABLE, [], checkpoint_column="_updated_ts"),
        case(TABLE, [], checkpoint_column="_source_file_modified_ts"),
        case(TABLE, [], checkpoint_column="_valid_from"),
        # The modified_date column may have a metadata name (VAL-05).
        case(TABLE, [], modified_date="_created_ts"),
    ],
    "CFG-15": [
        case(TABLE, ["CFG-15"], checkpoint_column="load_id", drop_columns=["load_id"]),
        case(TABLE, ["CFG-15"], checkpoint_column="load_id", drop_columns=["LOAD_ID"]),
        case(TABLE, ["CFG-15"], checkpoint_column="load_id", select_columns=["id", "updated_at"]),
        case(TABLE, ["CFG-15"], order_column="seq", drop_columns=["seq"]),
        case(TABLE, ["CFG-15"], order_column="seq", select_columns=["id"]),
        case(TABLE, [], checkpoint_column="load_id", select_columns=["id", "load_id"]),
        case(TABLE, [], order_column="seq", select_columns=["id", "Seq"]),
        case(TABLE, ["CFG-15"], drop_columns=["id"]),
        case(TABLE, ["CFG-15"], merge_key=["id", "line"], select_columns=["id"]),
        case(TABLE, ["CFG-15"], partition_by=["region"], drop_columns=["region"]),
        case(TABLE, ["CFG-15"], partition_by=["region"], select_columns=["id"]),
        case(TABLE, ["CFG-15"], hash_include=["name"], drop_columns=["name"]),
        case(TABLE, ["CFG-15"], data_types={"amount": "int"}, select_columns=["id"]),
        case(
            TABLE,
            ["CFG-15"],
            write_mode="replace_where",
            replace_period="year_month",
            drop_columns=["year_month"],
        ),
        case(
            TABLE,
            [],
            write_mode="replace_where",
            replace_period="year_month",
            select_columns=["id", "year_month"],
        ),
        # Metadata generated in the run is added after the selection (CONF-04).
        case(REPLACE_FILE, [], partition_by=["_period"], select_columns=["id"]),
        case(TABLE, [], scd2=True, partition_by=["_is_current"], select_columns=["id"]),
        # hash_exclude only removes columns from the hash.
        case(TABLE, [], hash_exclude=["name"], drop_columns=["name"]),
        # The modified_date source column may be dropped: validity is already resolved (VAL-05).
        case(TABLE, [], drop_columns=["updated_at"]),
        case(TABLE, [], select_columns=["id"]),
    ],
    "CFG-16": [
        case(TABLE, ["CFG-16"], chunk_size=5),
        case(FILE, [], chunk_size=5),
    ],
    "CFG-17": [
        case(FILE, ["CFG-17"], write_mode="overwrite", chunk_size=5),
        case(FILE, [], write_mode="overwrite"),
        case(REPLACE_FILE, [], chunk_size=1),
    ],
    "CFG-18": [
        case(REPLACE_FILE, ["CFG-18"], replace_period_regex=DROP),
        case(REPLACE_FILE, ["CFG-18"], replace_period_format=DROP),
        case(
            REPLACE_FILE,
            ["CFG-18", "CFG-18"],
            replace_period_regex=DROP,
            replace_period_format=DROP,
        ),
        case(
            REPLACE_FILE,
            ["CFG-18"],
            replace_period_source="value",
            replace_period="2026-08",
            replace_period_format=DROP,
        ),
    ],
    "CFG-19": [
        case(TABLE, ["CFG-19"], write_mode="replace_where"),
        case(TABLE, [], write_mode="replace_where", replace_period="year_month"),
    ],
    "CFG-20": [
        case(REPLACE_FILE, ["CFG-20"], replace_period_source="value"),
        case(REPLACE_FILE, [], replace_period_source="value", replace_period="2026-08"),
    ],
    "CFG-21": [
        case(
            TABLE,
            ["CFG-21"],
            write_mode="replace_where",
            replace_period="ym",
            replace_period_source="path",
        ),
        case(
            TABLE,
            ["CFG-21"],
            write_mode="replace_where",
            replace_period="ym",
            replace_period_source="value",
        ),
        case(REPLACE_FILE, ["CFG-21"], replace_period_source="column"),
        case(
            TABLE,
            [],
            write_mode="replace_where",
            replace_period="ym",
            replace_period_source="column",
        ),
        case(REPLACE_FILE, [], replace_period_source="path"),
    ],
    "CFG-22": [
        case(TABLE, ["CFG-22"], strategy="fixed_query"),
        case(TABLE, ["CFG-22"], strategy="custom_query"),
        case(TABLE, [], strategy="fixed_query", query="SELECT * FROM bronze.orders"),
    ],
    "CFG-23": [
        case(TABLE, ["CFG-23"], gate_type="count"),
        case(TABLE, ["CFG-23"], gate_threshold=10),
        case(TABLE, [], gate_type="count", gate_threshold=10),
        case(TABLE, [], gate_type="percent", gate_threshold=2.5),
    ],
    "CFG-24": [
        case(TABLE, ["CFG-24"], dq_rules=[{"condition": "amount > 0"}]),
        case(TABLE, ["CFG-24"], dq_rules=[{"name": "", "condition": "amount > 0"}]),
        case(TABLE, ["CFG-24"], dq_rules=[{"name": "positive_amount"}]),
        case(
            TABLE,
            ["CFG-24"],
            dq_rules=[
                {"name": "positive_amount", "condition": "amount > 0"},
                {"name": "positive_amount", "condition": "amount >= 0"},
            ],
        ),
        case(
            TABLE,
            ["CFG-24"],
            dq_rules=[
                {"name": "positive_amount", "condition": "amount > 0", "action": "drop"},
            ],
        ),
        case(TABLE, ["CFG-24"], dq_rules=["amount > 0"]),
        case(TABLE, ["CFG-24"], dq_rules={"name": "positive_amount", "condition": "amount > 0"}),
        case(
            TABLE,
            [],
            dq_rules=[
                {"name": "positive_amount", "condition": "amount > 0"},
                {"name": "known_status", "condition": "status IN ('A', 'B')", "action": "warn"},
                {"name": "has_customer", "condition": "customer_id IS NOT NULL", "action": "fail"},
                {"name": "valid_email", "condition": "email LIKE '%@%'", "action": "quarantine"},
            ],
        ),
    ],
    "CFG-25": [
        case(TABLE, ["CFG-25"], modifed_date="updated_at"),
        case(TABLE, ["CFG-25"], path_pattern="*.parquet"),
        case(TABLE, ["CFG-25"], discovery="file_compare"),
        case(TABLE, ["CFG-25"], read_options={"header": "true"}),
        case(FILE, ["CFG-25"], strategy="fixed_query"),
        case(FILE, ["CFG-25"], query="SELECT 1"),
        case(TABLE, ["CFG-25"], read_options={"header": "true"}, discovery="incremental"),
        # Default values of the other source type are accepted.
        case(FILE, [], strategy="checkpoint_column"),
        case(TABLE, [], discovery="incremental", read_options={}),
        case(
            TABLE,
            ["CFG-25"],
            dq_rules=[
                {"name": "positive_amount", "condition": "amount > 0", "acton": "warn"},
            ],
        ),
        case(
            FILE,
            [],
            path_pattern="**/*.parquet",
            discovery="file_compare",
            read_options={"mergeSchema": "true"},
        ),
    ],
    "CFG-27": [
        case(TABLE, ["CFG-27"], drop_columns=["_modified_date"]),
        case(TABLE, ["CFG-27"], select_columns=["id", "_created_ts"]),
        case(TABLE, ["CFG-27"], select_columns=["id", "_Run_Id"]),
        case(FILE, ["CFG-27"], drop_columns=["_source_file_path"]),
        case(REPLACE_FILE, ["CFG-27"], drop_columns=["_period"]),
        # Metadata the run does not generate is a source column (CONF-04).
        case(TABLE, [], drop_columns=["_source_file_path", "_source_file_modified_ts"]),
        case(APPEND_TABLE, [], select_columns=["id", "_updated_ts"]),
    ],
    "CFG-26": [
        case(TABLE, ["CFG-26"], write_mode="merge"),
        case(TABLE, ["CFG-26"], source=""),
        case(TABLE, ["CFG-26"], run_id=""),
        case(FILE, ["CFG-26"], file_format=""),
        case(FILE, ["CFG-26"], read_options="header=true"),
        case(FILE, ["CFG-26"], discovery="newest"),
        case(FILE, ["CFG-26"], chunk_size=0),
        case(FILE, ["CFG-26"], chunk_size=True),
        case(FILE, ["CFG-26"], chunk_size="5"),
        case(FILE, ["CFG-26"], chunk_size=2.5),
        case(TABLE, ["CFG-26"], strategy="query"),
        case(TABLE, ["CFG-26"], latest_load_only="true"),
        case(FILE, ["CFG-26"], modified_date_source="header"),
        case(TABLE, ["CFG-26"], modified_date_format=""),
        case(TABLE, ["CFG-26"], rename_columns=[{"a": "b", "c": "d"}]),
        case(TABLE, ["CFG-26"], rename_columns=[{"a": "b"}, {"a": "c"}]),
        case(TABLE, ["CFG-26"], rename_columns=["a"]),
        case(TABLE, ["CFG-26"], rename_columns={"a": ""}),
        case(TABLE, ["CFG-26"], select_columns="id"),
        case(TABLE, ["CFG-26"], drop_columns=["x", 1]),
        case(TABLE, ["CFG-26"], data_types={"amount": 1}),
        case(TABLE, ["CFG-26"], rules="positive_amount"),
        case(TABLE, ["CFG-26"], gate_type="ratio", gate_threshold=1),
        case(TABLE, ["CFG-26"], gate_type="count", gate_threshold=-1),
        case(TABLE, ["CFG-26"], gate_type="count", gate_threshold="10"),
        case(TABLE, ["CFG-26"], gate_type="percent", gate_threshold=101),
        case(TABLE, ["CFG-26"], merge_key=[]),
        case(TABLE, ["CFG-26"], merge_key=""),
        case(TABLE, ["CFG-26"], scd2="yes"),
        case(TABLE, ["CFG-26"], merge_schema=1),
        case(TABLE, ["CFG-26"], partition_by="region"),
        case(REPLACE_FILE, ["CFG-26"], replace_period_source="folder"),
        case(TABLE, [], gate_type="count", gate_threshold=150),
        case(TABLE, [], gate_type="percent", gate_threshold=0),
        case(TABLE, [], gate_type="percent", gate_threshold=100),
        case(FILE, [], chunk_size=1),
        case(TABLE, [], rename_columns=[{"CUST CD": "customer_id"}]),
    ],
}


@pytest.mark.parametrize(
    ("base", "changes", "expected"),
    [
        pytest.param(*c, id=f"{group}-{n}")
        for group, cases in CASES.items()
        for n, c in enumerate(cases, start=1)
    ],
)
def test_rules(base, changes, expected):
    assert rule_ids(base, **changes) == expected


def test_every_rule_has_a_rejected_case():
    rules = {f"CFG-{n:02d}" for n in range(1, 28)}
    rejected = {rule for rule in rules for c in CASES.get(rule, []) if rule in c[2]}
    assert rejected == rules


def test_messages_cite_the_rule_and_the_parameter():
    issues = PipelineConfig.from_dict(params(TABLE, merge_key=DROP)).find_issues()
    assert [str(i) for i in issues] == ["CFG-03: write_mode 'upsert' requires merge_key"]


def test_rules_use_overridden_parameter_values():
    # ENUM-02: values come from the enum classes, not from literals.
    WriteMode.UPSERT = "merge"
    assert rule_ids(TABLE, write_mode="merge") == []
    assert rule_ids(TABLE, write_mode="upsert") == ["CFG-26"]
    assert rule_ids(TABLE, write_mode="merge", merge_key=DROP) == ["CFG-03"]


def test_cfg_14_uses_overridden_metadata_names():
    # CKP-05 with ENUM-02: the names generated in the run are the current ones.
    MetadataColumns.CREATED_TS = "_silver_created_ts"
    assert rule_ids(TABLE, checkpoint_column="_created_ts") == []
    assert rule_ids(TABLE, checkpoint_column="_silver_created_ts") == ["CFG-14"]


def test_wrong_types_do_not_break_other_rules():
    ids = rule_ids(
        TABLE,
        merge_key=5,
        select_columns="id",
        drop_columns=7,
        order_column=["seq"],
        dq_rules="x",
        checkpoint_column=1,
    )
    assert sorted(set(ids)) == ["CFG-07", "CFG-24", "CFG-26"]
