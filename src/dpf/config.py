"""Pipeline configuration (spec section 3) and its contracts (spec section 8).

``PipelineConfig.from_dict`` takes the flat parameter dictionary of section 3 and
groups it into the dataclasses below. It does not reject anything: every problem,
including unknown parameters and values of the wrong type, is reported together by
``validate()`` (CFG-*, ENUM-03).

Defaults that come from ``enums.py`` are read when the config is created, so an
override made in code before that is respected (ENUM-02).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import MISSING, dataclass, field, fields
from typing import Any

from dpf.enums import (
    Defaults,
    DiscoveryStrategy,
    MetadataColumns,
    ModifiedDateSource,
    ReadStrategy,
    ReplacePeriodSource,
    WriteMode,
)
from dpf.errors import ConfigIssue, ConfigValidationError


@dataclass(kw_only=True)
class SourceConfig(ABC):
    """Where the data comes from (3.1). Specialized by source type (SRC-01)."""

    source: str | None = None

    @property
    @abstractmethod
    def is_file_source(self) -> bool: ...


@dataclass(kw_only=True)
class FileSourceConfig(SourceConfig):
    """File source parameters (3.2)."""

    file_format: str
    read_options: dict[str, Any] = field(default_factory=dict)
    discovery: str = field(default_factory=lambda: DiscoveryStrategy.INCREMENTAL)
    chunk_size: int | None = None
    path_pattern: str | None = None

    @property
    def is_file_source(self) -> bool:
        return True


@dataclass(kw_only=True)
class TableSourceConfig(SourceConfig):
    """Table source parameters (3.3)."""

    strategy: str = field(default_factory=lambda: ReadStrategy.CHECKPOINT_COLUMN)
    query: str | None = None
    checkpoint_column: str | None = None
    latest_load_only: bool = False

    @property
    def is_file_source(self) -> bool:
        return False


@dataclass(kw_only=True)
class ValidityConfig:
    """Validity and order parameters (3.4)."""

    modified_date: str | None = None
    modified_date_source: str = field(default_factory=lambda: ModifiedDateSource.COLUMN)
    modified_date_format: str = field(default_factory=lambda: Defaults.DATETIME_FORMAT)
    modified_date_regex: str | None = None
    order_column: str | None = None


@dataclass(kw_only=True)
class ConformConfig:
    """Conform parameters (3.5). ``rename_columns`` is normalized to one dict (CONF-02)."""

    rename_columns: dict[str, str] = field(default_factory=dict)
    select_columns: list[str] | None = None
    drop_columns: list[str] | None = None
    hash_include: list[str] | None = None
    hash_exclude: list[str] | None = None


@dataclass(kw_only=True)
class DQConfig:
    """Data Quality parameters (3.6)."""

    data_types: dict[str, str] = field(default_factory=dict)
    dq_rules: list[dict[str, Any]] = field(default_factory=list)
    rules: list[Any] = field(default_factory=list)
    quarantine_table: str | None = None
    gate_type: str | None = None
    gate_threshold: float | None = None


@dataclass(kw_only=True)
class TargetConfig:
    """Target and write parameters (3.1 and 3.7). ``merge_key`` is normalized to a list."""

    target: str | None = None
    write_mode: str | None = None
    merge_key: list[str] | None = None
    scd2: bool = False
    merge_schema: bool = True
    partition_by: list[str] | None = None
    replace_period_source: str | None = None
    replace_period: str | None = None
    replace_period_regex: str | None = None
    replace_period_format: str | None = None


FILE_SOURCE_PARAMS = frozenset(f.name for f in fields(FileSourceConfig))
TABLE_SOURCE_PARAMS = frozenset(f.name for f in fields(TableSourceConfig))
_SECTIONS: dict[str, type] = {
    "validity": ValidityConfig,
    "conform": ConformConfig,
    "dq": DQConfig,
    "target": TargetConfig,
}
KNOWN_PARAMS = (
    FILE_SOURCE_PARAMS
    | TABLE_SOURCE_PARAMS
    | {"run_id"}
    | {f.name for cls in _SECTIONS.values() for f in fields(cls)}
)


@dataclass(kw_only=True)
class PipelineConfig:
    """The whole configuration of a pipeline (spec section 8).

    ``extra_params`` keeps the parameters ``from_dict`` could not place: unknown
    names and parameters of the other source type. ``validate()`` reports them.
    """

    source: SourceConfig
    target: TargetConfig
    validity: ValidityConfig = field(default_factory=ValidityConfig)
    conform: ConformConfig = field(default_factory=ConformConfig)
    dq: DQConfig = field(default_factory=DQConfig)
    run_id: str | None = None
    extra_params: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, params: Mapping[str, Any]) -> PipelineConfig:
        """Builds the config from the flat parameters of section 3.

        A parameter set to ``None`` counts as not set, and so does a parameter of the
        other source type set to its default value (e.g. ``latest_load_only=False``
        in a file source). The source is a file source when ``file_format`` is set
        (SRC-01).
        """
        if not isinstance(params, Mapping):
            raise TypeError(f"params must be a mapping, got {type(params).__name__}")
        given = {key: value for key, value in params.items() if value is not None}

        if "file_format" in given:
            source_cls, source_params = FileSourceConfig, FILE_SOURCE_PARAMS
            other_defaults = _field_defaults(TableSourceConfig)
        else:
            source_cls, source_params = TableSourceConfig, TABLE_SOURCE_PARAMS
            other_defaults = _field_defaults(FileSourceConfig)

        sections: dict[str, dict[str, Any]] = {name: {} for name in _SECTIONS}
        section_of = {f.name: name for name, sc in _SECTIONS.items() for f in fields(sc)}
        source_kwargs: dict[str, Any] = {}
        extra: dict[str, Any] = {}
        run_id = None

        for key, value in given.items():
            if key in source_params:
                source_kwargs[key] = value
            elif key in section_of:
                sections[section_of[key]][key] = value
            elif key == "run_id":
                run_id = value
            elif not _is_default(other_defaults, key, value):
                extra[key] = value

        target = sections["target"]
        if isinstance(target.get("merge_key"), str):
            target["merge_key"] = [target["merge_key"]]
        conform = sections["conform"]
        if "rename_columns" in conform:
            conform["rename_columns"] = _normalize_rename(conform["rename_columns"])

        return cls(
            source=source_cls(**source_kwargs),
            validity=ValidityConfig(**sections["validity"]),
            conform=ConformConfig(**sections["conform"]),
            dq=DQConfig(**sections["dq"]),
            target=TargetConfig(**sections["target"]),
            run_id=run_id,
            extra_params=extra,
        )

    # -- Derived values used by the rules ---------------------------------------------

    @property
    def is_file_source(self) -> bool:
        return self.source.is_file_source

    @property
    def has_validity(self) -> bool:
        """Whether validity is defined (VAL-01)."""
        v = self.validity
        if v.modified_date_source in (ModifiedDateSource.FILE_MTIME, ModifiedDateSource.FILE_PATH):
            return True
        return v.modified_date is not None and v.modified_date_source in (
            ModifiedDateSource.COLUMN,
            ModifiedDateSource.VALUE,
        )

    @property
    def checkpoint_column(self) -> str | None:
        """Checkpoint column of a table source, by CKP-02. ``None`` in a file source."""
        if not isinstance(self.source, TableSourceConfig):
            return None
        if self.source.checkpoint_column is not None:
            return self.source.checkpoint_column
        if self.validity.modified_date_source == ModifiedDateSource.COLUMN:
            return self.validity.modified_date
        return None

    @property
    def replace_period_source(self) -> str:
        """The period source, with the default of the source type (PER-01)."""
        if self.target.replace_period_source is not None:
            return self.target.replace_period_source
        return ReplacePeriodSource.PATH if self.is_file_source else ReplacePeriodSource.COLUMN

    @property
    def generated_metadata_columns(self) -> list[str]:
        """Metadata columns this run writes to the target (META-01), with current names."""
        t = self.target
        columns = [MetadataColumns.RUN_ID, MetadataColumns.CREATED_TS]
        if t.write_mode == WriteMode.UPSERT or t.scd2 is True:
            columns.append(MetadataColumns.UPDATED_TS)
        if self.has_validity:
            columns.append(MetadataColumns.MODIFIED_DATE)
        if self.is_file_source:
            columns += [MetadataColumns.SOURCE_FILE_PATH, MetadataColumns.SOURCE_FILE_MODIFIED_TS]
        if t.write_mode == WriteMode.REPLACE_WHERE:
            columns.append(MetadataColumns.PERIOD)
        if t.scd2 is True:
            columns += [
                MetadataColumns.VALID_FROM,
                MetadataColumns.VALID_TO,
                MetadataColumns.IS_CURRENT,
                MetadataColumns.VERSION,
            ]
        return columns

    # -- Validation -------------------------------------------------------------------

    def find_issues(self) -> list[ConfigIssue]:
        """Every problem in the config and in the current enum values."""
        from dpf.validation import find_config_issues

        return find_config_issues(self)

    def validate(self) -> None:
        """Raises ``ConfigValidationError`` listing every issue found (CFG-*, ENUM-03)."""
        issues = self.find_issues()
        if issues:
            raise ConfigValidationError(issues)


def _field_defaults(cls: type) -> dict[str, Any]:
    """Default values of a dataclass, with factories called now (ENUM-02)."""
    defaults = {}
    for f in fields(cls):
        if f.default is not MISSING:
            defaults[f.name] = f.default
        elif f.default_factory is not MISSING:
            defaults[f.name] = f.default_factory()
    return defaults


def _is_default(defaults: dict[str, Any], key: str, value: Any) -> bool:
    # The type check keeps 0 from matching False.
    return key in defaults and type(value) is type(defaults[key]) and value == defaults[key]


def _normalize_rename(value: Any) -> Any:
    """Turns a list of single-pair dicts into one dict (CONF-02).

    Any other shape is returned unchanged, for ``validate()`` to report.
    """
    if isinstance(value, Mapping):
        return dict(value)
    if not isinstance(value, list):
        return value
    merged: dict[Any, Any] = {}
    for entry in value:
        if not isinstance(entry, Mapping) or len(entry) != 1:
            return value
        ((old, new),) = entry.items()
        if old in merged:
            return value
        merged[old] = new
    return merged
