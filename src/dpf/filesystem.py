"""Access to the file system (PRI-03).

Every listing, check and move goes through a ``FileSystemAdapter``, so the rest
of the framework does not depend on the environment it runs in.
``HadoopFileSystemAdapter`` is the default implementation.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class FileInfo:
    """A listed file.

    - ``path``: the file's identity, in the same form Spark reports in
      ``_metadata.file_path``: a URI with special characters percent-encoded
      (SRC-04). It is the value written to ``_source_file_path``.
    - ``relative_path``: the path below the listed folder, ``/``-separated and
      not encoded. ``path_pattern`` and the ignored prefixes apply to it
      (DISC-01, DISC-06).
    - ``size``: in bytes.
    - ``modification_time``: timezone-aware, with the precision Spark reports
      in ``_metadata.file_modification_time`` (SRC-04).
    """

    path: str
    relative_path: str
    size: int
    modification_time: datetime

    def __post_init__(self) -> None:
        if self.modification_time.tzinfo is None:
            raise ValueError(f"modification_time of {self.path!r} must be timezone-aware")


class FileSystemAdapter(ABC):
    """Interface to the file system (PRI-03).

    Methods take paths as they are written in the configuration and as Spark's
    readers accept them: not percent-encoded.
    """

    @abstractmethod
    def list_files(self, path: str, recursive: bool = True) -> list[FileInfo]:
        """Every file below ``path``, hidden ones included; folders are not returned."""

    @abstractmethod
    def exists(self, path: str) -> bool:
        """Whether ``path`` exists, as a file or as a folder."""

    @abstractmethod
    def move(self, src: str, dst: str) -> None:
        """Moves the file ``src`` to the path ``dst``, creating its folders.

        Fails if ``dst`` already exists.
        """


class HadoopFileSystemAdapter(FileSystemAdapter):
    """Default adapter: Spark's Hadoop ``FileSystem`` API, through the session's JVM.

    It reaches every file system the Spark session is configured to read. It
    needs a classic Spark session; in sessions without JVM access, such as Spark
    Connect, pass another ``FileSystemAdapter``.
    """

    def __init__(self, spark: Any) -> None:
        try:
            self._jvm = spark._jvm
            self._conf = spark._jsc.hadoopConfiguration()
        except Exception as error:
            raise TypeError(
                "HadoopFileSystemAdapter needs a Spark session with JVM access; "
                "pass another FileSystemAdapter for this session"
            ) from error
        if self._jvm is None:
            raise TypeError("HadoopFileSystemAdapter needs a Spark session with JVM access")

    def list_files(self, path: str, recursive: bool = True) -> list[FileInfo]:
        root, fs = self._resolve(path)
        root_dir = fs.makeQualified(root).toUri().getPath().rstrip("/")
        files = []
        statuses = fs.listFiles(root, recursive)
        while statuses.hasNext():
            status = statuses.next()
            file_path = status.getPath()
            decoded = file_path.toUri().getPath()
            if not decoded.startswith(root_dir + "/"):
                raise RuntimeError(f"listed file {decoded!r} is not below {root_dir!r}")
            files.append(
                FileInfo(
                    path=self._spark_path(file_path),
                    relative_path=decoded[len(root_dir) + 1 :],
                    size=status.getLen(),
                    modification_time=_EPOCH + timedelta(milliseconds=status.getModificationTime()),
                )
            )
        return files

    def exists(self, path: str) -> bool:
        hadoop_path, fs = self._resolve(path)
        return bool(fs.exists(hadoop_path))

    def move(self, src: str, dst: str) -> None:
        src_path, fs = self._resolve(src)
        dst_path = self._jvm.org.apache.hadoop.fs.Path(dst)
        if fs.exists(dst_path):
            raise FileExistsError(dst)
        parent = dst_path.getParent()
        if parent is not None:
            fs.mkdirs(parent)
        if not fs.rename(src_path, dst_path):
            raise OSError(f"could not move {src!r} to {dst!r}")

    def _resolve(self, path: str) -> tuple[Any, Any]:
        hadoop_path = self._jvm.org.apache.hadoop.fs.Path(path)
        return hadoop_path, hadoop_path.getFileSystem(self._conf)

    def _spark_path(self, hadoop_path: Any) -> str:
        # Spark builds its file paths from strings, so the URI is rebuilt the
        # same way to match _metadata.file_path (SRC-04).
        return self._jvm.org.apache.hadoop.fs.Path(hadoop_path.toString()).toUri().toString()
