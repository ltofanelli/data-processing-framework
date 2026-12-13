"""Errors raised by the framework."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class ConfigIssue:
    """One rejected combination, identified by the spec rule it breaks."""

    rule_id: str
    message: str

    def __str__(self) -> str:
        return f"{self.rule_id}: {self.message}"


class ConfigValidationError(ValueError):
    """Raised by ``PipelineConfig.validate()`` with every issue found, not only the first."""

    def __init__(self, issues: Iterable[ConfigIssue]) -> None:
        self.issues = list(issues)
        lines = "\n".join(f"- {issue}" for issue in self.issues)
        super().__init__(f"Invalid configuration:\n{lines}")

    @property
    def rule_ids(self) -> list[str]:
        return [issue.rule_id for issue in self.issues]


class RunError(RuntimeError):
    """Raised when a run cannot go on (ERR-01). The message cites the rule."""

    def __init__(self, rule_id: str, message: str) -> None:
        self.rule_id = rule_id
        super().__init__(f"{rule_id}: {message}")


class DiscoveryError(RunError):
    """Raised when file discovery cannot plan the batches."""
