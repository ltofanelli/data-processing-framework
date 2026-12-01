"""Valid base configurations and helpers shared by the tests."""

from typing import Any

from dpf import PipelineConfig

#: Marks a parameter to remove from the base configuration.
DROP = object()

TABLE = {
    "source": "bronze.orders",
    "target": "silver.orders",
    "write_mode": "upsert",
    "merge_key": "id",
    "modified_date": "updated_at",
}

FILE = {
    "source": "/raw/system_x/orders",
    "file_format": "parquet",
    "target": "bronze.orders",
    "write_mode": "append",
}


def params(base: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """A copy of ``base`` with ``changes`` applied; ``DROP`` removes a parameter."""
    result = dict(base)
    for name, value in changes.items():
        if value is DROP:
            result.pop(name, None)
        else:
            result[name] = value
    return result


def rule_ids(base: dict[str, Any], **changes: Any) -> list[str]:
    config = PipelineConfig.from_dict(params(base, **changes))
    return [issue.rule_id for issue in config.find_issues()]
