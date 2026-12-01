"""Unit tests for slow-log reader helpers."""

from __future__ import annotations

import gzip
from io import StringIO
from pathlib import Path

import pandas as pd

from mysqlslowlog import reader


MARIADB_HEADER = """# Time: 220716  0:00:02
# User@Host: boldserver[boldserver] @ localhost []
# Thread_id: 414264  Schema: boldb  QC_hit: No
# Query_time: 1.326844  Lock_time: 0.000244  Rows_sent: 100  Rows_examined: 252803
"""

MYSQL8_HEADER = """# Time: 2026-11-28T21:05:44.287256Z
# User@Host:  xforum[xforum] @ localhost []  Id: 36145163
# Query_time: 2.221155  Lock_time: 0.000007 Rows_sent: 11  Rows_examined: 316430
"""

MARIADB_LEGACY_HEADER = """# Time: 261129 20:00:03
# User@Host: oldserver[oldserver] @ localhost []
# Thread_id: 105186604  Schema: forum  QC_hit: No
"""


def test_parse_timestamp_from_mariadb_fixture_header() -> None:
    assert reader._parse_timestamp(MARIADB_HEADER) == pd.Timestamp("2022-07-16 00:00:02")


def test_parse_timestamp_from_mysql8_header_converts_utc_to_naive() -> None:
    timestamp = reader._parse_timestamp(MYSQL8_HEADER)
    assert timestamp == pd.Timestamp("2026-11-28 21:05:44.287256")
    assert timestamp.tz is None


def test_parse_timestamp_from_legacy_header() -> None:
    assert reader._parse_timestamp(MARIADB_LEGACY_HEADER) == pd.Timestamp("2026-11-29 20:00:03")


def test_parse_timestamp_returns_none_without_time_header() -> None:
    assert reader._parse_timestamp("# Query_time: 1.0\nSELECT 1;") is None


def test_parse_properties_normalizes_keys_and_ignores_technical_fields() -> None:
    header = """# Thread_id: 414264
# User@Host: boldserver[boldserver] @ localhost []
# Tmp_table_on_disk: Yes
# Merge passes: 2
"""
    assert reader._parse_properties(header) == {
        "tmp_table_on_disk": "Yes",
        "merge_passes": "2",
    }


def test_parse_properties_extracts_multiple_fields_from_one_line() -> None:
    header = """# Query_time: 1.035716  Lock_time: 0.000066  Rows_sent: 0  Rows_examined: 328594
# Rows_affected: 76  Bytes_sent: 54
# Full_scan: No  Full_join: No  Tmp_table: Yes  Tmp_table_on_disk: Yes
# Filesort: Yes  Filesort_on_disk: No  Merge_passes: 0
"""
    assert reader._parse_properties(header) == {
        "query_time": "1.035716",
        "lock_time": "0.000066",
        "rows_sent": "0",
        "rows_examined": "328594",
        "rows_affected": "76",
        "bytes_sent": "54",
        "full_scan": "No",
        "full_join": "No",
        "tmp_table": "Yes",
        "tmp_table_on_disk": "Yes",
        "filesort": "Yes",
        "filesort_on_disk": "No",
        "merge_passes": "0",
    }


def test_split_sql_removes_comments_database_and_timestamp_from_fixture() -> None:
    block = MARIADB_HEADER + "use forumsp;\nSET timestamp=1657918802;\nSELECT 1;\n"
    assert reader._split_sql(block) == "SELECT 1;"


def test_split_sql_keeps_multiline_query_and_ignores_comment_lines() -> None:
    block = "# Time: 220714  0:00:10\nSELECT 1\n# not SQL\nFROM dual;"
    assert reader._split_sql(block) == "SELECT 1\nFROM dual;"


def test_iter_sql_events_splits_repeated_set_timestamp() -> None:
    block = """# Thread_id: 1  Schema: db
SET timestamp=1657961380;
SELECT 1;
# User@Host: user
# Query_time: 1.0
SET timestamp=1657961380;
SELECT 2;
"""
    events = list(reader._iter_sql_events(block))

    assert len(events) == 2
    assert reader._split_sql(events[0]).endswith("SELECT 1;")
    assert reader._split_sql(events[1]) == "SELECT 2;"


def test_read_splits_repeated_sql_events(tmp_path: Path) -> None:
    path = tmp_path / "slow.log"
    path.write_text(
        "# Time: 220716 11:49:40\n"
        "# User@Host: user  @ localhost []\n"
        "# Thread_id: 501515  Schema: db  QC_hit: No\n"
        "# Query_time: 1.0  Lock_time: 0.1  Rows_sent: 1  Rows_examined: 1\n"
        "SET timestamp=1657961380;\nSELECT 1;\n"
        "# User@Host: user  @ localhost []\n"
        "# Query_time: 1.1  Lock_time: 0.1  Rows_sent: 1  Rows_examined: 1\n"
        "SET timestamp=1657961381;\nSELECT 2;\n",
        encoding="utf-8",
    )

    frame = reader.read(path)

    assert frame["timestamp"].tolist() == [
        pd.Timestamp("2022-07-16 11:49:40"),
        pd.Timestamp("2022-07-16 11:49:41"),
    ]
    assert frame["sqltext"].tolist() == ["SELECT 1;", "SELECT 2;"]


def test_iter_delimited_text_splits_delimiter_across_chunks(monkeypatch) -> None:
    monkeypatch.setattr(reader, "READ_CHUNK_SIZE", 3)
    assert list(reader._iter_delimited_text(StringIO("one<>two<>tail"), "<>")) == [
        "one",
        "two",
        "tail",
    ]


def test_iter_delimited_text_splits_time_delimiter_across_chunks(monkeypatch) -> None:
    monkeypatch.setattr(reader, "READ_CHUNK_SIZE", 4)
    text = "# Time: 220716  0:00:02\nSELECT 1;\n# Time: 220716  0:00:03\nSELECT 2;"
    assert list(reader._iter_delimited_text(StringIO(text), reader._TIME_BLOCK_DELIMITER)) == [
        "# Time: 220716  0:00:02\nSELECT 1;",
        " 220716  0:00:03\nSELECT 2;",
    ]


def test_read_parses_records_when_time_delimiter_spans_chunks(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(reader, "READ_CHUNK_SIZE", 4)
    path = tmp_path / "slow.log"
    path.write_text(
        "# Time: 220716  0:00:02\nSELECT 1;\n"
        "# Time: 220716  0:00:03\nSELECT 2;",
        encoding="utf-8",
    )
    frame = reader.read(path)
    assert frame["timestamp"].tolist() == [
        pd.Timestamp("2022-07-16 00:00:02"),
        pd.Timestamp("2022-07-16 00:00:03"),
    ]
    assert frame["sqltext"].tolist() == ["SELECT 1;", "SELECT 2;"]


def test_iter_delimited_text_returns_no_chunks_for_empty_stream() -> None:
    assert list(reader._iter_delimited_text(StringIO(""), "\n")) == []


def test_open_slow_log_reads_plain_utf8_file(tmp_path: Path) -> None:
    path = tmp_path / "slow.log"
    path.write_text("запрос", encoding="utf-8")
    with reader._open_slow_log(path) as stream:
        assert stream.read() == "запрос"


def test_open_slow_log_reads_gzip_case_insensitive_suffix(tmp_path: Path) -> None:
    path = tmp_path / "slow.LOG.GZ"
    with gzip.open(path, "wt", encoding="utf-8") as stream:
        stream.write("SELECT 1;")
    with reader._open_slow_log(path) as stream:
        assert stream.read() == "SELECT 1;"
