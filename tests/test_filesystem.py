"""FileInfo and FileSystemAdapter without Spark (PRI-03).

The Hadoop adapter is tested with Spark in tests/spark.
"""

from datetime import datetime

import pytest
from helpers import at

from dpf import FileInfo, FileSystemAdapter, HadoopFileSystemAdapter


def test_file_info_requires_a_timezone_aware_time():
    # SRC-04: times are compared with the target's, so they must be instants.
    with pytest.raises(ValueError, match="timezone-aware"):
        FileInfo(
            path="file:/a.csv",
            relative_path="a.csv",
            size=1,
            modification_time=datetime(2026, 8, 1),
        )


def test_file_info_is_immutable():
    file = FileInfo(path="file:/a.csv", relative_path="a.csv", size=1, modification_time=at(0))
    with pytest.raises(AttributeError):
        file.size = 2


def test_adapter_is_an_interface():
    with pytest.raises(TypeError):
        FileSystemAdapter()


class _ConnectLikeSession:
    """A session without JVM access, like Spark Connect."""

    @property
    def _jvm(self):
        raise AttributeError("no JVM")


def test_hadoop_adapter_rejects_a_session_without_jvm():
    with pytest.raises(TypeError, match="another FileSystemAdapter"):
        HadoopFileSystemAdapter(_ConnectLikeSession())
