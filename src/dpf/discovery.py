"""File discovery: which files each batch reads (DISC-*, PER-02, PER-04, PER-05).

The planning works on the listing returned by a ``FileSystemAdapter`` and on
the state already read from the target, so it does not need Spark.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache
from typing import TypeVar

from dpf.config import PipelineConfig
from dpf.enums import Defaults, DiscoveryStrategy, ReplacePeriodSource, WriteMode
from dpf.errors import DiscoveryError
from dpf.filesystem import FileInfo, FileSystemAdapter

#: Spark skips files and folders whose name starts with one of these, and
#: files being copied, so discovery never selects them (DISC-01).
SPARK_HIDDEN_PREFIXES = ("_", ".")
SPARK_COPYING_SUFFIX = "._COPYING_"

_T = TypeVar("_T")


@dataclass(frozen=True)
class FileBatch:
    """Files read together and written in one commit.

    ``periods`` holds the periods the batch replaces, as found in the path
    (PER-02); it is empty outside ``replace_where``.
    """

    files: tuple[FileInfo, ...]
    periods: tuple[str, ...] = ()


def list_source_files(fs: FileSystemAdapter, config: PipelineConfig) -> list[FileInfo]:
    """The files of ``source`` that discovery considers (DISC-01, DISC-06, DISC-11)."""
    source = config.source.source
    if not fs.exists(source):
        raise DiscoveryError("DISC-11", f"source {source!r} does not exist")
    pattern = config.source.path_pattern
    return [
        file
        for file in fs.list_files(source, recursive=True)
        if not is_ignored(file.relative_path)
        and (pattern is None or matches_pattern(file.relative_path, pattern))
    ]


def plan_file_batches(
    files: Sequence[FileInfo],
    config: PipelineConfig,
    *,
    max_modified_ts: datetime | None = None,
    written_paths: Iterable[str] | None = None,
) -> list[FileBatch]:
    """Groups the listed files into batches, in the order they must be written.

    ``files`` comes from ``list_source_files``. The target state is
    ``max_modified_ts`` (largest ``_source_file_modified_ts``) for ``incremental``
    and ``written_paths`` (distinct ``_source_file_path``) for ``file_compare``;
    ``None`` means the target does not exist. An empty list means no new data.
    """
    if max_modified_ts is not None and max_modified_ts.tzinfo is None:
        raise ValueError("max_modified_ts must be timezone-aware")
    target = config.target
    chunk_size = config.source.chunk_size

    replace_where = target.write_mode == WriteMode.REPLACE_WHERE
    if replace_where:
        periods = _periods(files, target.replace_period_regex)
        if config.replace_period_source == ReplacePeriodSource.VALUE:
            return [_period_value_batch(files, periods, target.replace_period)]

    new = _select_new(files, config.source.discovery, max_modified_ts, written_paths)
    if not new:
        return []  # DISC-08
    if target.write_mode == WriteMode.OVERWRITE:
        return [FileBatch(tuple(_sorted(files)))]  # DISC-09
    if replace_where:
        return _period_batches(files, new, periods, chunk_size)  # PER-04
    return [FileBatch(tuple(chunk)) for chunk in _chunks(_sorted(new), chunk_size)]  # DISC-07


def is_ignored(relative_path: str) -> bool:
    """Whether a listed file is left out of discovery (DISC-01)."""
    parts = relative_path.split("/")
    if parts[-1].endswith(SPARK_COPYING_SUFFIX):
        return True
    prefixes = SPARK_HIDDEN_PREFIXES + tuple(Defaults.IGNORED_PREFIXES)
    return any(part.startswith(prefixes) for part in parts)


def matches_pattern(relative_path: str, pattern: str) -> bool:
    """Whether a path relative to ``source`` matches the ``path_pattern`` glob (DISC-06)."""
    return _glob_regex(pattern).fullmatch(relative_path) is not None


@lru_cache(maxsize=64)
def _glob_regex(pattern: str) -> re.Pattern[str]:
    """``*`` and ``?`` stay within a folder; ``**`` as a whole segment matches any folders."""
    segments = pattern.split("/")
    regex = []
    for index, segment in enumerate(segments):
        last = index == len(segments) - 1
        if segment == "**":
            regex.append(".*" if last else "(?:[^/]*/)*")
        else:
            regex.append(_glob_segment(segment) + ("" if last else "/"))
    return re.compile("".join(regex))


def _glob_segment(segment: str) -> str:
    regex = []
    i = 0
    while i < len(segment):
        char = segment[i]
        if char == "*":
            while i + 1 < len(segment) and segment[i + 1] == "*":
                i += 1
            regex.append("[^/]*")
        elif char == "?":
            regex.append("[^/]")
        elif char == "[" and (end := segment.find("]", i + 2)) != -1:
            content = segment[i + 1 : end]
            negate = content.startswith("!")
            if negate:
                content = content[1:]
            escaped = re.escape(content).replace(r"\-", "-")
            regex.append(f"[{'^/' if negate else ''}{escaped}]")
            i = end
        else:
            regex.append(re.escape(char))
        i += 1
    return "".join(regex)


def _select_new(
    files: Sequence[FileInfo],
    discovery: str,
    max_modified_ts: datetime | None,
    written_paths: Iterable[str] | None,
) -> list[FileInfo]:
    if discovery == DiscoveryStrategy.FILE_COMPARE:
        if written_paths is None:
            return list(files)
        written = set(written_paths)
        return [file for file in files if file.path not in written]  # DISC-05
    if max_modified_ts is None:
        return list(files)
    # DISC-02, DISC-04: strictly greater, so a tie with the target is not read.
    return [file for file in files if file.modification_time > max_modified_ts]


def _periods(files: Sequence[FileInfo], regex: str | None) -> dict[str, str]:
    """The period of each file, from ``replace_period_regex`` (PER-02)."""
    pattern = re.compile(regex or "")
    if pattern.groups < 1:
        raise DiscoveryError("PER-02", f"replace_period_regex {regex!r} has no capture group")
    periods = {}
    missing = []
    for file in files:
        match = pattern.search(file.path)
        period = match.group(1) if match else None
        if period:
            periods[file.path] = period
        else:
            missing.append(file.path)
    if missing:
        listed = "\n".join(f"- {path}" for path in missing)
        raise DiscoveryError(
            "PER-02", f"replace_period_regex {regex!r} finds no period in:\n{listed}"
        )
    return periods


def _period_value_batch(
    files: Sequence[FileInfo], periods: dict[str, str], value: str | None
) -> FileBatch:
    """PER-05: the files of one period, ignoring the checkpoint."""
    chosen = [file for file in files if periods[file.path] == value]
    if not chosen:
        raise DiscoveryError("PER-05", f"no file of period {value!r} in the source")
    return FileBatch(tuple(_sorted(chosen)), (str(value),))


def _period_batches(
    files: Sequence[FileInfo],
    new: Sequence[FileInfo],
    periods: dict[str, str],
    chunk_size: int | None,
) -> list[FileBatch]:
    """PER-04: whole periods, in the order of their newest file; chunk_size counts periods."""
    by_period: dict[str, list[FileInfo]] = defaultdict(list)
    for file in files:
        by_period[periods[file.path]].append(file)
    selected = {periods[file.path] for file in new}
    ordered = sorted(selected, key=lambda period: max(map(_sort_key, by_period[period])))
    batches = []
    for chunk in _chunks(ordered, chunk_size):
        chunk_files = [file for period in chunk for file in by_period[period]]
        batches.append(FileBatch(tuple(_sorted(chunk_files)), tuple(chunk)))
    return batches


def _sort_key(file: FileInfo) -> tuple[datetime, str]:
    return (file.modification_time, file.path)  # DISC-03


def _sorted(files: Iterable[FileInfo]) -> list[FileInfo]:
    return sorted(files, key=_sort_key)


def _chunks(items: Sequence[_T], size: int | None) -> list[Sequence[_T]]:
    if not size:
        return [items]
    return [items[start : start + size] for start in range(0, len(items), size)]
