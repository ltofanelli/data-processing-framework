"""Configuration checks (spec section 6), run before any read.

Each ``_cfg_XX`` function implements one rule and returns its issues. Checks never
stop at the first problem: ``find_config_issues`` returns all of them. Values of the
wrong type are reported by CFG-26 and ignored by the other rules, so one mistake does
not produce a cascade of messages.

Column names are compared case-insensitively, as in CONF-03.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from numbers import Real
from typing import TYPE_CHECKING, Any

from dpf.enums import (
    DiscoveryStrategy,
    DQAction,
    GateType,
    ModifiedDateSource,
    ReadStrategy,
    ReplacePeriodSource,
    WriteMode,
    find_enum_issues,
)
from dpf.errors import ConfigIssue

if TYPE_CHECKING:
    from dpf.config import PipelineConfig

_DQ_RULE_KEYS = ("name", "condition", "action")


def find_config_issues(config: PipelineConfig) -> list[ConfigIssue]:
    issues = find_enum_issues()
    for check in _CHECKS:
        issues.extend(check(config))
    return issues


# -- Helpers ---------------------------------------------------------------------------


def _is_text(value: Any) -> bool:
    return isinstance(value, str) and value != ""


def _is_text_list(value: Any) -> bool:
    return isinstance(value, list) and all(_is_text(item) for item in value)


def _text_list(value: Any) -> list[str]:
    """The value as a list of names, or ``[]`` when it has the wrong type (CFG-26)."""
    return value if _is_text_list(value) else []


def _key(name: str) -> str:
    return name.casefold()


def _is_text_dict(value: Any) -> bool:
    return isinstance(value, dict) and all(_is_text(k) and _is_text(v) for k, v in value.items())


def _issue(rule_id: str, message: str) -> ConfigIssue:
    return ConfigIssue(rule_id, message)


# -- CFG-01 to CFG-24 ------------------------------------------------------------------


def _cfg_01(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.target.target is None:
        yield _issue("CFG-01", "target is required")
    if config.target.write_mode is None:
        yield _issue("CFG-01", "write_mode is required")
    if config.source.source is None:
        query_strategies = (ReadStrategy.FIXED_QUERY, ReadStrategy.CUSTOM_QUERY)
        if config.is_file_source or config.source.strategy not in query_strategies:
            yield _issue("CFG-01", "source is required, except with fixed_query or custom_query")


def _cfg_02(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.target.merge_key is not None and not config.has_validity:
        yield _issue(
            "CFG-02",
            "merge_key requires validity: modified_date with modified_date_source "
            "'column' or 'value', or modified_date_source 'file_mtime' or 'file_path' (VAL-01)",
        )


def _cfg_03(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.target.write_mode == WriteMode.UPSERT and config.target.merge_key is None:
        yield _issue("CFG-03", "write_mode 'upsert' requires merge_key")


def _cfg_04(config: PipelineConfig) -> Iterator[ConfigIssue]:
    mode = config.target.write_mode
    if config.target.scd2 is True and mode in (WriteMode.APPEND, WriteMode.REPLACE_WHERE):
        yield _issue(
            "CFG-04", f"scd2 is only accepted with 'upsert' or 'overwrite', not {mode!r} (SCD-01)"
        )


def _cfg_05(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.validity.order_column is not None and config.target.merge_key is None:
        yield _issue("CFG-05", "order_column requires merge_key")


def _cfg_06(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.conform.hash_include is not None and config.conform.hash_exclude is not None:
        yield _issue("CFG-06", "hash_include and hash_exclude are mutually exclusive")


def _cfg_07(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.conform.select_columns is not None and config.conform.drop_columns is not None:
        yield _issue("CFG-07", "select_columns and drop_columns are mutually exclusive")


def _cfg_08(config: PipelineConfig) -> Iterator[ConfigIssue]:
    v = config.validity
    if v.modified_date_source == ModifiedDateSource.FILE_PATH and v.modified_date_regex is None:
        yield _issue("CFG-08", "modified_date_source 'file_path' requires modified_date_regex")


def _cfg_09(config: PipelineConfig) -> Iterator[ConfigIssue]:
    v = config.validity
    if v.modified_date_regex is not None and v.modified_date_source != ModifiedDateSource.FILE_PATH:
        yield _issue(
            "CFG-09",
            "modified_date_regex only applies with modified_date_source 'file_path', "
            f"not {v.modified_date_source!r}",
        )


def _cfg_10(config: PipelineConfig) -> Iterator[ConfigIssue]:
    source = config.validity.modified_date_source
    file_sources = (ModifiedDateSource.FILE_MTIME, ModifiedDateSource.FILE_PATH)
    if not config.is_file_source and source in file_sources:
        yield _issue(
            "CFG-10", f"modified_date_source {source!r} requires a file source (set file_format)"
        )


def _cfg_11(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if not config.is_file_source:
        return
    for name in ("checkpoint_column", "latest_load_only"):
        if name in config.extra_params:
            yield _issue(
                "CFG-11", f"{name} does not apply to a file source: discovery decides what is new"
            )


def _cfg_12(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.is_file_source or config.target.write_mode != WriteMode.APPEND:
        return
    if config.source.strategy == ReadStrategy.CUSTOM_QUERY:
        return
    if config.checkpoint_column is None:
        yield _issue(
            "CFG-12",
            "append with a table source needs checkpoint_column, modified_date as a column "
            "or custom_query; otherwise every run writes the same data again (CKP-11)",
        )


def _cfg_13(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.is_file_source:
        return  # Reported by CFG-11.
    if config.source.latest_load_only is True and config.checkpoint_column is None:
        yield _issue(
            "CFG-13",
            "latest_load_only requires a checkpoint column: checkpoint_column, "
            "or modified_date as a column (CKP-02)",
        )


def _cfg_14(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.is_file_source:
        return  # Reported by CFG-11.
    column = config.source.checkpoint_column
    if not _is_text(column):
        return
    if _key(column) in _generated_keys(config):
        yield _issue(
            "CFG-14",
            f"checkpoint_column {column!r} is a metadata column generated in the run; rename it "
            "in rename_columns or write it under another name in the previous layer (CKP-05)",
        )


def _columns_used_after_selection(config: PipelineConfig) -> list[tuple[str, str]]:
    """(parameter, column) pairs the run or the next run reads after the selection (CFG-15).

    Metadata generated in the run is left out: it is added after the selection (CONF-04).
    """
    used: list[tuple[str, str]] = []
    if not config.is_file_source and _is_text(config.source.checkpoint_column):
        used.append(("checkpoint_column", config.source.checkpoint_column))
    if _is_text(config.validity.order_column):
        used.append(("order_column", config.validity.order_column))
    used += [("merge_key", name) for name in _text_list(config.target.merge_key)]
    used += [("partition_by", name) for name in _text_list(config.target.partition_by)]
    if (
        config.target.write_mode == WriteMode.REPLACE_WHERE
        and config.replace_period_source == ReplacePeriodSource.COLUMN
        and _is_text(config.target.replace_period)
    ):
        used.append(("replace_period", config.target.replace_period))
    used += [("hash_include", name) for name in _text_list(config.conform.hash_include)]
    if _is_text_dict(config.dq.data_types):
        used += [("data_types", name) for name in config.dq.data_types]

    generated = _generated_keys(config)
    return [(param, column) for param, column in used if _key(column) not in generated]


def _generated_keys(config: PipelineConfig) -> set[str]:
    return {_key(name) for name in config.generated_metadata_columns if _is_text(name)}


def _cfg_15(config: PipelineConfig) -> Iterator[ConfigIssue]:
    select = config.conform.select_columns
    selected = {_key(name) for name in _text_list(select)}
    dropped = {_key(name) for name in _text_list(config.conform.drop_columns)}
    for param, column in _columns_used_after_selection(config):
        if _key(column) in dropped:
            yield _issue("CFG-15", f"{param} {column!r} is removed by drop_columns")
        if _is_text_list(select) and _key(column) not in selected:
            yield _issue("CFG-15", f"{param} {column!r} is missing from select_columns")


def _cfg_16(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if not config.is_file_source and "chunk_size" in config.extra_params:
        yield _issue("CFG-16", "chunk_size only applies to a file source")


def _cfg_17(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if (
        config.is_file_source
        and config.source.chunk_size is not None
        and config.target.write_mode == WriteMode.OVERWRITE
    ):
        yield _issue(
            "CFG-17", "chunk_size does not apply to 'overwrite': it writes a single batch (WRT-03)"
        )


def _cfg_18(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if not config.is_file_source or config.target.write_mode != WriteMode.REPLACE_WHERE:
        return
    for name in ("replace_period_regex", "replace_period_format"):
        if getattr(config.target, name) is None:
            yield _issue("CFG-18", f"replace_where with a file source requires {name}")


def _cfg_19(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if (
        not config.is_file_source
        and config.target.write_mode == WriteMode.REPLACE_WHERE
        and config.target.replace_period is None
    ):
        yield _issue(
            "CFG-19", "replace_where with a table source requires replace_period (period column)"
        )


def _cfg_20(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if (
        config.target.replace_period_source == ReplacePeriodSource.VALUE
        and config.target.replace_period is None
    ):
        yield _issue("CFG-20", "replace_period_source 'value' requires replace_period")


def _cfg_21(config: PipelineConfig) -> Iterator[ConfigIssue]:
    period_source = config.target.replace_period_source
    if period_source is None:
        return
    if config.is_file_source:
        allowed = (ReplacePeriodSource.PATH, ReplacePeriodSource.VALUE)
    else:
        allowed = (ReplacePeriodSource.COLUMN,)
    if period_source in ReplacePeriodSource.values() and period_source not in allowed:
        kind = "file" if config.is_file_source else "table"
        yield _issue(
            "CFG-21",
            f"replace_period_source {period_source!r} does not apply to a {kind} source (PER-01)",
        )


def _cfg_22(config: PipelineConfig) -> Iterator[ConfigIssue]:
    if config.is_file_source:
        return
    strategy = config.source.strategy
    if strategy in (ReadStrategy.FIXED_QUERY, ReadStrategy.CUSTOM_QUERY) and (
        config.source.query is None
    ):
        yield _issue("CFG-22", f"strategy {strategy!r} requires query")


def _cfg_23(config: PipelineConfig) -> Iterator[ConfigIssue]:
    has_type = config.dq.gate_type is not None
    has_threshold = config.dq.gate_threshold is not None
    if has_type and not has_threshold:
        yield _issue("CFG-23", "gate_type requires gate_threshold")
    if has_threshold and not has_type:
        yield _issue("CFG-23", "gate_threshold requires gate_type")


def _cfg_24(config: PipelineConfig) -> Iterator[ConfigIssue]:
    rules = config.dq.dq_rules
    if not isinstance(rules, list):
        yield _issue("CFG-24", "dq_rules must be a list of rules")
        return
    seen: set[str] = set()
    for position, rule in enumerate(rules, start=1):
        label = f"dq_rules entry {position}"
        if not isinstance(rule, dict):
            yield _issue("CFG-24", f"{label} must be a dict with name and condition")
            continue
        name = rule.get("name")
        if not _is_text(name):
            yield _issue("CFG-24", f"{label} requires name")
        elif _key(name) in seen:
            yield _issue("CFG-24", f"{label}: rule name {name!r} is duplicated")
        else:
            seen.add(_key(name))
            label = f"dq_rules entry {name!r}"
        if not _is_text(rule.get("condition")):
            yield _issue("CFG-24", f"{label} requires condition")
        action = rule.get("action")
        if action is not None and action not in DQAction.values():
            yield _issue(
                "CFG-24", f"{label}: action must be one of {DQAction.values()}, got {action!r}"
            )


# -- CFG-25 to CFG-27 ------------------------------------------------------------------


def _cfg_25(config: PipelineConfig) -> Iterator[ConfigIssue]:
    from dpf.config import FILE_SOURCE_PARAMS, KNOWN_PARAMS, TABLE_SOURCE_PARAMS

    covered_elsewhere = {"checkpoint_column", "latest_load_only", "chunk_size"}  # CFG-11, CFG-16
    for name in config.extra_params:
        if name in covered_elsewhere:
            continue
        if name not in KNOWN_PARAMS:
            yield _issue("CFG-25", f"unknown parameter {name!r}")
        elif config.is_file_source and name in TABLE_SOURCE_PARAMS:
            yield _issue("CFG-25", f"{name} only applies to a table source")
        elif not config.is_file_source and name in FILE_SOURCE_PARAMS:
            yield _issue("CFG-25", f"{name} only applies to a file source (set file_format)")

    rules = config.dq.dq_rules
    if isinstance(rules, list):
        for position, rule in enumerate(rules, start=1):
            if isinstance(rule, dict):
                for key in rule:
                    if key not in _DQ_RULE_KEYS:
                        yield _issue("CFG-25", f"dq_rules entry {position}: unknown key {key!r}")


def _cfg_26(config: PipelineConfig) -> Iterator[ConfigIssue]:
    def bad(name: str, expected: str, value: Any) -> ConfigIssue:
        return _issue("CFG-26", f"{name} must be {expected}, got {value!r}")

    def one_of(name: str, value: Any, values: list[object]) -> Iterator[ConfigIssue]:
        if value is not None and value not in values:
            yield bad(name, f"one of {values}", value)

    def text(name: str, value: Any) -> Iterator[ConfigIssue]:
        if value is not None and not _is_text(value):
            yield bad(name, "a non-empty string", value)

    def text_list(name: str, value: Any) -> Iterator[ConfigIssue]:
        if value is not None and not _is_text_list(value):
            yield bad(name, "a list of non-empty strings", value)

    def boolean(name: str, value: Any) -> Iterator[ConfigIssue]:
        if not isinstance(value, bool):
            yield bad(name, "True or False", value)

    s, v, c, d, t = config.source, config.validity, config.conform, config.dq, config.target

    yield from text("source", s.source)
    yield from text("run_id", config.run_id)
    if config.is_file_source:
        yield from text("file_format", s.file_format)
        if not isinstance(s.read_options, dict):
            yield bad("read_options", "a dict", s.read_options)
        yield from one_of("discovery", s.discovery, DiscoveryStrategy.values())
        if s.chunk_size is not None and (
            isinstance(s.chunk_size, bool) or not isinstance(s.chunk_size, int) or s.chunk_size < 1
        ):
            yield bad("chunk_size", "an integer >= 1", s.chunk_size)
        yield from text("path_pattern", s.path_pattern)
    else:
        yield from one_of("strategy", s.strategy, ReadStrategy.values())
        yield from text("query", s.query)
        yield from text("checkpoint_column", s.checkpoint_column)
        yield from boolean("latest_load_only", s.latest_load_only)

    yield from text("modified_date", v.modified_date)
    yield from one_of("modified_date_source", v.modified_date_source, ModifiedDateSource.values())
    yield from text("modified_date_format", v.modified_date_format)
    yield from text("modified_date_regex", v.modified_date_regex)
    yield from text("order_column", v.order_column)

    if not _is_text_dict(c.rename_columns):
        yield bad(
            "rename_columns",
            "a dict or a list of single-pair dicts (source name -> final name), "
            "each source name once",
            c.rename_columns,
        )
    for name in ("select_columns", "drop_columns", "hash_include", "hash_exclude"):
        yield from text_list(name, getattr(c, name))

    if not _is_text_dict(d.data_types):
        yield bad("data_types", "a dict of column -> Spark type", d.data_types)
    if not isinstance(d.rules, list):
        yield bad("rules", "a list of DQRule", d.rules)
    yield from text("quarantine_table", d.quarantine_table)
    yield from one_of("gate_type", d.gate_type, GateType.values())
    yield from _gate_threshold(d.gate_type, d.gate_threshold, bad)

    yield from text("target", t.target)
    yield from one_of("write_mode", t.write_mode, WriteMode.values())
    if t.merge_key is not None and (not _is_text_list(t.merge_key) or not t.merge_key):
        yield bad("merge_key", "a column name or a non-empty list of column names", t.merge_key)
    yield from boolean("scd2", t.scd2)
    yield from boolean("merge_schema", t.merge_schema)
    yield from text_list("partition_by", t.partition_by)
    period_sources = ReplacePeriodSource.values()
    yield from one_of("replace_period_source", t.replace_period_source, period_sources)
    for name in ("replace_period", "replace_period_regex", "replace_period_format"):
        yield from text(name, getattr(t, name))


def _gate_threshold(
    gate_type: Any, threshold: Any, bad: Callable[[str, str, Any], ConfigIssue]
) -> Iterator[ConfigIssue]:
    if threshold is None:
        return
    if isinstance(threshold, bool) or not isinstance(threshold, Real) or threshold < 0:
        yield bad("gate_threshold", "a number >= 0", threshold)
    elif gate_type == GateType.PERCENT and threshold > 100:
        yield bad("gate_threshold", "between 0 and 100 with gate_type 'percent'", threshold)


def _cfg_27(config: PipelineConfig) -> Iterator[ConfigIssue]:
    generated = _generated_keys(config)
    for param in ("select_columns", "drop_columns"):
        for column in _text_list(getattr(config.conform, param)):
            if _key(column) in generated:
                yield _issue(
                    "CFG-27",
                    f"{param} cannot list {column!r}: it is a metadata column generated in the "
                    "run, and selection only applies to source columns (CONF-04)",
                )


_CHECKS: tuple[Callable[[PipelineConfig], Any], ...] = (
    _cfg_01,
    _cfg_02,
    _cfg_03,
    _cfg_04,
    _cfg_05,
    _cfg_06,
    _cfg_07,
    _cfg_08,
    _cfg_09,
    _cfg_10,
    _cfg_11,
    _cfg_12,
    _cfg_13,
    _cfg_14,
    _cfg_15,
    _cfg_16,
    _cfg_17,
    _cfg_18,
    _cfg_19,
    _cfg_20,
    _cfg_21,
    _cfg_22,
    _cfg_23,
    _cfg_24,
    _cfg_25,
    _cfg_26,
    _cfg_27,
)
