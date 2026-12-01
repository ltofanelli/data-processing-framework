"""Acceptance scenarios of spec section 9 that only involve configuration, and the
README examples, which must stay valid configurations."""

import pytest

from dpf import ConfigValidationError, PipelineConfig


def test_ac_11_upsert_without_merge_key_is_rejected():
    config = PipelineConfig.from_dict(
        {
            "source": "bronze.orders",
            "target": "silver.orders",
            "write_mode": "upsert",
            "modified_date": "updated_at",
        }
    )
    with pytest.raises(ConfigValidationError) as error:
        config.validate()
    assert error.value.rule_ids == ["CFG-03"]


AC_12_BASE = {
    "source": "bronze.orders",
    "target": "silver.orders",
    "write_mode": "append",
}


def test_ac_12_checkpoint_on_a_generated_metadata_column_is_rejected():
    config = PipelineConfig.from_dict({**AC_12_BASE, "checkpoint_column": "_created_ts"})
    with pytest.raises(ConfigValidationError) as error:
        config.validate()
    assert error.value.rule_ids == ["CFG-14"]


def test_ac_12_checkpoint_on_a_renamed_metadata_column_is_accepted():
    config = PipelineConfig.from_dict(
        {
            **AC_12_BASE,
            "rename_columns": [{"_created_ts": "_bronze_created_ts"}],
            "checkpoint_column": "_bronze_created_ts",
        }
    )
    config.validate()


README_EXAMPLES = {
    "table to table with SCD2": {
        "source": "bronze.customers",
        "target": "silver.customers",
        "write_mode": "upsert",
        "merge_key": "customer_id",
        "modified_date": "updated_at",
        "scd2": True,
        "rename_columns": [{"CUST_CD": "customer_id"}, {"CUST_NM": "name"}],
        "data_types": {"customer_id": "int"},
        "dq_rules": [{"name": "valid_email", "condition": "email LIKE '%@%'"}],
        "quarantine_table": "silver.customers_quarantine",
    },
    "reading with a query": {
        "strategy": "fixed_query",
        "query": """
            SELECT s.sale_id,
                   s.amount,
                   c.segment,
                   GREATEST(s.updated_at, c.updated_at) AS updated_at
            FROM silver.sales s
            JOIN silver.customers c
              ON c.customer_id = s.customer_id
             AND c._is_current
        """,
        "target": "gold.fact_sales",
        "write_mode": "upsert",
        "merge_key": "sale_id",
        "modified_date": "updated_at",
    },
    "files to a Delta table": {
        "source": "/raw/system_x/customers",
        "file_format": "parquet",
        "target": "bronze.customers",
        "write_mode": "append",
        "chunk_size": 5,
    },
}


@pytest.mark.parametrize("example", README_EXAMPLES.values(), ids=README_EXAMPLES.keys())
def test_readme_examples_are_valid(example):
    PipelineConfig.from_dict(example).validate()
