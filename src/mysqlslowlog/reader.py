"""Read MySQL slow-log files into pandas objects."""

from __future__ import annotations

import gzip
import re
from datetime import datetime
from pathlib import Path
from typing import TextIO

import pandas as pd

READ_CHUNK_SIZE = 65_536

# Output columns are grouped by their resulting pandas type. For example, a
# slow-log entry can contain:
# # Time: 220716  0:00:02`, `Schema: boldb` and a
# SELECT statement (strings), `Rows_sent: 100` (integer), `Query_time: 1.326844`
# (float), and `Full_scan: No` (boolean).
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
# Combine the typed groups above into the stable DataFrame column order; for
# example, slow-log stats include `Query_time` and `Filesort_on_disk`.
COLUMN_NAMES = (
    COLUMN_NAMES_TIMESTAMP
    + COLUMN_NAMES_STRING
    + COLUMN_NAMES_INTEGER
    + COLUMN_NAMES_FLOAT
    + COLUMN_NAMES_BOOLEAN
)

# Stat keys include output columns plus common slow-log metadata. For example:
# # Thread_id: 1576235  Schema: boldb  QC_hit: No` demonstrates metadata keys;
# stats lines use keys such as `Rows_sent` and `Query_time`.
_STAT_KEYS = set(COLUMN_NAMES) | {
    "user@host",
    "thread_id",
    "qc_hit",
    "id",
    "priority_queue",
}
# Escape key punctuation and allow either spaces or underscores in key names.
# Thus `Rows_sent:` is matched, as would be `Rows sent:`.
_STAT_KEY_PATTERN = "|".join(
    re.escape(key).replace("_", r"[\s_]+")
    for key in sorted(_STAT_KEYS, key=len, reverse=True)
)
# Capture each key/value pair up to the next recognized key or end of line.
# Example: `Query_time: 1.326844  Lock_time: 0.000244 Rows_sent: 100`.
_STAT_LINE = re.compile(
    rf"(?P<key>{_STAT_KEY_PATTERN}):\s*"
    rf"(?P<value>.*?)(?=\s+(?:{_STAT_KEY_PATTERN}):\s*|$)",
    re.IGNORECASE,
)
# ISO-form timestamp example: `# Time: 2026-11-28T21:05:44.287256Z`.
_ISO_TIME = re.compile(r"^#\s*Time:\s*(\d{4}-\d{2}-\d{2}T[^\s]+)", re.MULTILINE)
# Legacy timestamp example: `# Time: 220716  0:00:02`.
_LEGACY_TIME = re.compile(r"^#\s*Time:\s*(\d{6})\s+(\d{1,2}:\d{2}:\d{2})", re.MULTILINE)
# Find schema in a comment line; for example, `# Thread_id: 414264  Schema: boldb  QC_hit: No`.
_SCHEMA_LINE = re.compile(r"(?:^|\s)Schema:\s*([^\s]+)", re.MULTILINE)
# Remove a SQL USE directive, including its terminating semicolon; example: `use bvfsp;`.
_USE_DATABASE = re.compile(r"\n?use\s+([^;]+);", re.IGNORECASE)
# Remove the timestamp-setting statement from query text; example: `SET timestamp=1657918802;`.
_SET_TIMESTAMP = re.compile(r"\n?SET\s+timestamp\s*=\s*\d+;", re.IGNORECASE)
_TECHNICAL_PROPERTIES = {"user@host", "thread_id"}


def myreadlines(stream: TextIO, newline: str) -> object:
    """Yield text chunks split by an exact newline delimiter."""
    buf = ""
    while True:
        while newline in buf:
            pos = buf.index(newline)
            yield buf[:pos]
            buf = buf[pos + len(newline):]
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


def _split_sql(block: str) -> str:
    lines = block.splitlines()
    sql_lines: list[str] = []
    for line in lines:
        if not line.startswith("#"):
            sql_lines.append(line)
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
            # Normalize whitespace in a matched key to underscores. For
            # example, `Query time` becomes the output key `query_time`.
            key = re.sub(r"\s+", "_", match.group("key").strip().lower())
            if key not in _TECHNICAL_PROPERTIES:
                properties[key] = match.group("value").strip()
    return properties


def read(filename: str | Path, save_sql: bool = True) -> pd.DataFrame:
    """Read a MySQL slow-log file or gzip file into a pandas DataFrame."""
    data = {name: [] for name in COLUMN_NAMES}

    with _open_slow_log(filename) as stream:
        text = stream.read()

    # Split immediately before each timestamp header. For example, two
    # consecutive entries may start with `# Time: 220714  0:00:10` and
    # `# Time: 220714  0:00:50`, each beginning a separate query block.
    blocks = re.split(r"(?=^#\s*Time:\s*)", text, flags=re.MULTILINE)
    for block in blocks:
        timestamp = _parse_timestamp(block)
        if timestamp is None:
            continue

        record = _parse_properties(block)
        record["timestamp"] = timestamp

        schema_match = _SCHEMA_LINE.search(block)
        if schema_match:
            record["schema"] = schema_match.group(1)
        else:
            # Fallback for logs where schema appears in SQL rather than a
            # comment; for example, a query can start with `use xforum_d;`.
            use_match = re.search(r"^use\s+([^;]+);", _split_sql(block), re.IGNORECASE | re.MULTILINE)
            if use_match:
                record["schema"] = use_match.group(1).strip()

        record["sqltext"] = _split_sql(block) if save_sql else ""

        for name in COLUMN_NAMES:
            data[name].append(record.get(name))

    frame = pd.DataFrame.from_dict(data)

    bool_replace_map = {"No": False, "Yes": True}
    for name in COLUMN_NAMES_BOOLEAN:
        frame[name] = frame[name].map(bool_replace_map).fillna(False).astype("bool")

    for name in COLUMN_NAMES_FLOAT:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").astype("float64")

    for name in COLUMN_NAMES_INTEGER:
        frame[name] = pd.to_numeric(frame[name], errors="coerce").fillna(0).astype("int64")

    frame["timestamp"] = pd.to_datetime(frame["timestamp"], errors="coerce")
    return frame
