"""Data processing framework built on Spark and Delta Lake. See docs/spec.md."""

from dpf.config import (
    ConformConfig,
    DQConfig,
    FileSourceConfig,
    PipelineConfig,
    SourceConfig,
    TableSourceConfig,
    TargetConfig,
    ValidityConfig,
)
from dpf.enums import (
    Defaults,
    DiscoveryStrategy,
    DQAction,
    GateType,
    MetadataColumns,
    ModifiedDateSource,
    ReadStrategy,
    ReplacePeriodSource,
    WriteMode,
)
from dpf.errors import ConfigIssue, ConfigValidationError

__version__ = "1.0.0a0"

__all__ = [
    "ConfigIssue",
    "ConfigValidationError",
    "ConformConfig",
    "DQAction",
    "DQConfig",
    "Defaults",
    "DiscoveryStrategy",
    "FileSourceConfig",
    "GateType",
    "MetadataColumns",
    "ModifiedDateSource",
    "PipelineConfig",
    "ReadStrategy",
    "ReplacePeriodSource",
    "SourceConfig",
    "TableSourceConfig",
    "TargetConfig",
    "ValidityConfig",
    "WriteMode",
]
