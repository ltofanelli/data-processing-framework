"""Names and values that can be changed per installation or per run (ENUM-01).

These are plain classes with attributes, not ``enum.Enum``, so a value can be
overridden in code before a run (ENUM-02)::

    MetadataColumns.RUN_ID = "_bronze_run_id"

An override applies to the whole Python process until it is undone (ENUM-04).
"""

from __future__ import annotations

from dpf.errors import ConfigIssue
from dpf.naming import has_invalid_characters


class _Constants:
    """Base for the classes below: exposes the upper-case attributes as members."""

    @classmethod
    def members(cls) -> dict[str, object]:
        return {name: value for name, value in vars(cls).items() if name.isupper()}

    @classmethod
    def values(cls) -> list[object]:
        return list(cls.members().values())


class MetadataColumns(_Constants):
    """Names of the columns the framework writes (META-01, DQ-08)."""

    RUN_ID = "_run_id"
    CREATED_TS = "_created_ts"
    UPDATED_TS = "_updated_ts"
    MODIFIED_DATE = "_modified_date"
    SOURCE_FILE_PATH = "_source_file_path"
    SOURCE_FILE_MODIFIED_TS = "_source_file_modified_ts"
    PERIOD = "_period"
    VALID_FROM = "_valid_from"
    VALID_TO = "_valid_to"
    IS_CURRENT = "_is_current"
    VERSION = "_version"
    DQ_FAILED_RULES = "_dq_failed_rules"


class Defaults(_Constants):
    """Default values (VAL-03, SCD-03, DISC-01).

    ``SCD2_FIRST_VALID_FROM = None`` makes the first version start at its real
    validity; ``SCD2_CURRENT_VALID_TO = None`` leaves the current version open
    with a null ``_valid_to``.

    ``IGNORED_PREFIXES``: files and folders below the source whose name starts
    with one of these are not discovered, in addition to the ``_`` and ``.``
    names Spark never reads. Assign a new tuple or list, e.g. ``("tmp_",)``.
    """

    DATETIME_FORMAT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
    SCD2_FIRST_VALID_FROM: str | None = "1900-01-01"
    SCD2_CURRENT_VALID_TO: str | None = "9999-12-31"
    IGNORED_PREFIXES: tuple[str, ...] | list[str] = ()


class WriteMode(_Constants):
    APPEND = "append"
    OVERWRITE = "overwrite"
    REPLACE_WHERE = "replace_where"
    UPSERT = "upsert"


class ModifiedDateSource(_Constants):
    COLUMN = "column"
    FILE_MTIME = "file_mtime"
    FILE_PATH = "file_path"
    VALUE = "value"


class DiscoveryStrategy(_Constants):
    INCREMENTAL = "incremental"
    FILE_COMPARE = "file_compare"


class ReadStrategy(_Constants):
    CHECKPOINT_COLUMN = "checkpoint_column"
    FIXED_QUERY = "fixed_query"
    CUSTOM_QUERY = "custom_query"


class ReplacePeriodSource(_Constants):
    PATH = "path"
    VALUE = "value"
    COLUMN = "column"


class DQAction(_Constants):
    FAIL = "fail"
    QUARANTINE = "quarantine"
    WARN = "warn"


class GateType(_Constants):
    COUNT = "count"
    PERCENT = "percent"


VALUE_CLASSES: tuple[type[_Constants], ...] = (
    WriteMode,
    ModifiedDateSource,
    DiscoveryStrategy,
    ReadStrategy,
    ReplacePeriodSource,
    DQAction,
    GateType,
)


def find_enum_issues() -> list[ConfigIssue]:
    """Checks the current values, including overrides made in code (ENUM-03).

    Within each class, values must be non-empty strings without the characters
    CONF-03 replaces, and must not collide case-insensitively.
    """
    issues: list[ConfigIssue] = []

    for cls in (MetadataColumns, *VALUE_CLASSES):
        seen: dict[str, str] = {}
        for member, value in cls.members().items():
            label = f"{cls.__name__}.{member}"
            if not isinstance(value, str) or not value:
                issues.append(_issue(f"{label} must be a non-empty string, got {value!r}"))
                continue
            if has_invalid_characters(value):
                issues.append(_issue(f"{label} = {value!r} has characters Delta does not accept"))
            key = value.casefold()
            if key in seen:
                issues.append(
                    _issue(f"{label} and {cls.__name__}.{seen[key]} have the same value {value!r}")
                )
            else:
                seen[key] = member

    if not isinstance(Defaults.DATETIME_FORMAT, str) or not Defaults.DATETIME_FORMAT:
        issues.append(_issue("Defaults.DATETIME_FORMAT must be a non-empty string"))
    for member in ("SCD2_FIRST_VALID_FROM", "SCD2_CURRENT_VALID_TO"):
        value = getattr(Defaults, member)
        if value is not None and (not isinstance(value, str) or not value):
            issues.append(_issue(f"Defaults.{member} must be a non-empty string or None"))
    prefixes = Defaults.IGNORED_PREFIXES
    if not isinstance(prefixes, (list, tuple)) or not all(
        isinstance(p, str) and p and "/" not in p for p in prefixes
    ):
        issues.append(
            _issue(
                "Defaults.IGNORED_PREFIXES must be a list or tuple of non-empty strings "
                f"without '/', got {prefixes!r}"
            )
        )

    return issues


def _issue(message: str) -> ConfigIssue:
    return ConfigIssue("ENUM-03", message)
