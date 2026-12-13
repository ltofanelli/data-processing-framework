"""Valid base configurations and helpers shared by the tests."""

from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

from dpf import FileInfo, FileSystemAdapter, PipelineConfig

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


def at(minute: int) -> datetime:
    """A modification time ``minute`` minutes after a fixed instant."""
    return datetime(2026, 8, 1, 10, 0, tzinfo=UTC) + timedelta(minutes=minute)


class FakeFileSystem(FileSystemAdapter):
    """In-memory file system with one folder, ``root``, for tests without Spark."""

    def __init__(self, root: str = FILE["source"]) -> None:
        self.root = root.rstrip("/")
        self.files: dict[str, FileInfo] = {}

    def add(self, relative_path: str, minute: int = 0, size: int = 1) -> FileInfo:
        """Adds or rewrites a file modified at ``at(minute)``."""
        file = FileInfo(
            path=f"file:{quote(self.root)}/{quote(relative_path)}",
            relative_path=relative_path,
            size=size,
            modification_time=at(minute),
        )
        self.files[relative_path] = file
        return file

    def list_files(self, path: str, recursive: bool = True) -> list[FileInfo]:
        assert path.rstrip("/") == self.root and recursive
        return list(self.files.values())

    def exists(self, path: str) -> bool:
        return path.rstrip("/") == self.root

    def move(self, src: str, dst: str) -> None:
        raise NotImplementedError
