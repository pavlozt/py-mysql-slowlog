"""Read MySQL slow-log files into pandas objects."""

from __future__ import annotations

import gzip
import re
from datetime import datetime
from pathlib import Path
from typing import Iterator, TextIO

import pandas as pd

READ_CHUNK_SIZE = 65_536

# Output columns are grouped by their resulting pandas type. For example, a
# slow-log entry can contain a timestamp, schema and SQL statement (strings),
# Rows_sent (integer), Query_time (float), and Full_scan (boolean).
COLUMN_NAMES_TIMESTAMP = ["timestamp"]
COLUMN_NAMES_STRING = ["schema", "sqltext"]
COLUMN_NAMES_INTEGER = [
    "rows_sent",
    "rows_examined",
    "rows_affected",
    "bytes_sent",
    "tmp_table_sizes",
    "tmp_tables",
    "tmp_disk_tables",
    "merge_passes",
]
COLUMN_NAMES_FLOAT = ["query_time", "lock_time"]
COLUMN_NAMES_BOOLEAN = [
    "full_scan",
    "full_join",
    "tmp_table",
    "tmp_table_on_disk",
    "filesort",
    "filesort_on_disk",
]
# Keep a stable DataFrame column order by combining the typed groups above.
COLUMN_NAMES = (
    COLUMN_NAMES_TIMESTAMP
    + COLUMN_NAMES_STRING
    + COLUMN_NAMES_INTEGER
    + COLUMN_NAMES_FLOAT
    + COLUMN_NAMES_BOOLEAN
)

# Stat keys include output columns plus common slow-log metadata. For example,
# a Thread_id / Schema / QC_hit line contains metadata; stats lines use keys
# such as Query_time and Rows_sent.
_STAT_KEYS = set(COLUMN_NAMES) | {
    "user@host",
    "thread_id",
    "qc_hit",
    "id",
    "priority_queue",
}
# Accept spaces or underscores in property names (e.g. Rows sent / Rows_sent).
_STAT_KEY_PATTERN = "|".join(
    re.escape(key).replace("_", r"[\s_]+")
    for key in sorted(_STAT_KEYS, key=len, reverse=True)
)
# Capture each key/value pair up to the next recognized key or end of line.
_STAT_LINE = re.compile(
    rf"(?P<key>{_STAT_KEY_PATTERN}):\s*"
    rf"(?P<value>.*?)(?=\s+(?:{_STAT_KEY_PATTERN}):\s*|$)",
    re.IGNORECASE,
)
# ISO-form timestamp example: `# Time: 2026-11-28T21:05:44.287256Z`.
_ISO_TIME = re.compile(r"^#\s*Time:\s*(\d{4}-\d{2}-\d{2}T[^\s]+)", re.MULTILINE)
# Legacy timestamp example: `# Time: 220716  0:00:02`.
_LEGACY_TIME = re.compile(r"^#\s*Time:\s*(\d{6})\s+(\d{1,2}:\d{2}:\d{2})", re.MULTILINE)
# Schema is usually present in a comment line alongside Thread_id and QC_hit.
_SCHEMA_LINE = re.compile(r"(?:^|\s)Schema:\s*([^\s]+)", re.MULTILINE)
# Ignore the USE database directive and MySQL's per-query timestamp directive
# when collecting SQL text. They are log metadata, not query statements.
_USE_DATABASE = re.compile(r"^[ \t]*use\s+[^;]+;[ \t]*", re.IGNORECASE | re.MULTILINE)
_SET_TIMESTAMP = re.compile(r"^[ \t]*SET\s+timestamp\s*=\s*\d+;[ \t]*", re.IGNORECASE | re.MULTILINE)
_SET_TIMESTAMP_VALUE = re.compile(r"^[ \t]*SET\s+timestamp\s*=\s*(\d+);", re.IGNORECASE | re.MULTILINE)
_SET_TIMESTAMP_LINE = re.compile(r"(?m)^[ \t]*SET\s+timestamp\s*=\s*\d+;[ \t]*")
_USER_HOST_LINE = re.compile(r"(?m)^#\s*User@Host:")
_TECHNICAL_PROPERTIES = {"user@host", "thread_id"}
_TIME_BLOCK_DELIMITER = "\n# Time:"


def _iter_delimited_text(stream: TextIO, delimiter: str) -> Iterator[str]:
    """Yield text chunks split by an exact delimiter."""
    buf = ""
    while True:
        while delimiter in buf:
            pos = buf.index(delimiter)
            yield buf[:pos]
            buf = buf[pos + len(delimiter):]
        chunk = stream.read(READ_CHUNK_SIZE)
        if not chunk:
            if buf:
                yield buf
            break
        buf += chunk


def _open_slow_log(filename: str | Path) -> TextIO:
    path = Path(filename)
    if path.suffix.casefold() == ".gz":
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("rt", encoding="utf-8")


def _parse_timestamp(block: str) -> pd.Timestamp | None:
    iso_match = _ISO_TIME.search(block)
    if iso_match:
        # MySQL 8 writes UTC timestamps; return a timezone-naive UTC value.
        return pd.to_datetime(iso_match.group(1), utc=True).tz_localize(None)

    legacy_match = _LEGACY_TIME.search(block)
    if not legacy_match:
        return None

    date_text = legacy_match.group(1)
    time_text = legacy_match.group(2)
    year = 2000 + int(date_text[:2])
    month = int(date_text[2:4])
    day = int(date_text[4:6])
    hour, minute, second = (int(part) for part in time_text.split(":"))
    return pd.Timestamp(datetime(year, month, day, hour, minute, second))


def _parse_unix_timestamp(block: str, offset: pd.Timedelta = pd.Timedelta(0)) -> pd.Timestamp | None:
    """Parse SET timestamp and align it to the timezone shown by # Time."""
    match = _SET_TIMESTAMP_VALUE.search(block)
    if not match:
        return None
    try:
        timestamp = pd.to_datetime(int(match.group(1)), unit="s", utc=True).tz_localize(None)
    except (OverflowError, ValueError):
        return None
    return timestamp + offset


def _timestamp_offset(block: str) -> pd.Timedelta:
    """Match Unix SET timestamps to the slow-log server's displayed timezone."""
    displayed = _parse_timestamp(block)
    unix = _parse_unix_timestamp(block)
    if displayed is None or unix is None:
        return pd.Timedelta(0)
    return displayed - unix


def _split_sql(block: str) -> str:
    lines = block.splitlines()
    sql_lines = [line for line in lines if not line.startswith("#")]
    sql = "\n".join(sql_lines).strip()
    sql = _USE_DATABASE.sub("", sql)
    sql = _SET_TIMESTAMP.sub("", sql)
    return sql.strip()


def _parse_properties(block: str) -> dict[str, str]:
    properties: dict[str, str] = {}
    for line in block.splitlines():
        if not line.startswith("#"):
            continue
        for match in _STAT_LINE.finditer(line[1:].strip()):
            key = re.sub(r"\s+", "_", match.group("key").strip().lower())
            if key not in _TECHNICAL_PROPERTIES:
                properties[key] = match.group("value").strip()
    return properties


def _iter_sql_events(block: str) -> Iterator[str]:
    """Split a time block into records using event headers or SET timestamps."""
    user_headers = [match.start() for match in _USER_HOST_LINE.finditer(block)]
    if len(user_headers) > 1:
        starts = [0, *user_headers[1:]]
    else:
        set_timestamps = [match.start() for match in _SET_TIMESTAMP_LINE.finditer(block)]
        if len(set_timestamps) < 2:
            yield block
            return
        # Some MariaDB logs omit repeated User@Host headers. In those blocks,
        # each SET timestamp marks the next SQL event.
        starts = [0, *set_timestamps[1:]]

    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else len(block)
        yield block[start:end].rstrip()


def _record_from_block(
    block: str, save_sql: bool, timestamp_offset: pd.Timedelta = pd.Timedelta(0)
) -> dict[str, object] | None:
    timestamp = _parse_unix_timestamp(block, timestamp_offset) or _parse_timestamp(block)
    if timestamp is None:
        return None

    record: dict[str, object] = _parse_properties(block)
    record["timestamp"] = timestamp

    schema_match = _SCHEMA_LINE.search(block)
    if schema_match:
        record["schema"] = schema_match.group(1)
    else:
        sql = _split_sql(block)
        use_match = re.search(r"^use\s+([^;]+);", sql, re.IGNORECASE | re.MULTILINE)
        if use_match:
            record["schema"] = use_match.group(1).strip()

    sql = _split_sql(block)
    if not sql:
        return None
    record["sqltext"] = sql if save_sql else ""
    return record


def read(filename: str | Path, save_sql: bool = True) -> pd.DataFrame:
    """Read a MySQL slow-log file or gzip file into a pandas DataFrame."""
    data = {name: [] for name in COLUMN_NAMES}

    with _open_slow_log(filename) as stream:
        for block_number, block in enumerate(
            _iter_delimited_text(stream, _TIME_BLOCK_DELIMITER)
        ):
            # The splitter consumes the delimiter; restore the next block's
            # header so timestamp parsing sees the same format as the first.
            if block_number:
                block = "# Time:" + block
            offset = _timestamp_offset(block)

            for event in _iter_sql_events(block):
                record = _record_from_block(event, save_sql, offset)
                if record is None:
                    continue
                for name in COLUMN_NAMES:
                    data[name].append(record.get(name))

    frame = pd.DataFrame.from_dict(data)

    bool_replace_map = {"No": False, "False": False, "Yes": True, "True": True}
    for name in COLUMN_NAMES_BOOLEAN:
        frame[name] = frame[name].map(bool_replace_map).fillna(False).astype("bool")

    for name in COLUMN_NAMES_FLOAT:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").astype("float64")

    for name in COLUMN_NAMES_INTEGER:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").fillna(0).astype("int64")

    frame["timestamp"] = pd.to_datetime(frame["timestamp"], errors="coerce")
    return frame
