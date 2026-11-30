"""End-to-end tests for reading and processing slow-log files."""

from pathlib import Path

import pandas as pd
import pytest

from mysqlslowlog import read


DATA_DIRECTORY = Path(__file__).parent / "data"
SUPPORTED_SUFFIXES = {".log", ".gz"}
SAMPLE_FILES = sorted(
    path
    for path in DATA_DIRECTORY.rglob("*")
    if path.is_file() and path.suffix.casefold() in SUPPORTED_SUFFIXES
)


def test_integration_fixtures_are_present() -> None:
    assert DATA_DIRECTORY.is_dir()
    assert SAMPLE_FILES, f"No slow-log fixtures found under {DATA_DIRECTORY}"


@pytest.mark.parametrize("filename", SAMPLE_FILES, ids=lambda path: str(path.relative_to(DATA_DIRECTORY)))
def test_read_all_sample_files(filename: Path) -> None:
    frame = read(filename, save_sql=True)

    assert isinstance(frame, pd.DataFrame)
    assert list(frame.columns) == [
        "timestamp",
        "schema",
        "sqltext",
        "rows_sent",
        "rows_examined",
        "rows_affected",
        "bytes_sent",
        "tmp_table_sizes",
        "tmp_tables",
        "tmp_disk_tables",
        "merge_passes",
        "query_time",
        "lock_time",
        "full_scan",
        "full_join",
        "tmp_table",
        "tmp_table_on_disk",
        "filesort",
        "filesort_on_disk",
    ]
    assert len(frame) >= 1
    assert frame["timestamp"].dtype.kind == "M"
    assert frame["query_time"].dtype.kind == "f"
    assert frame["rows_sent"].dtype.kind in {"i", "u"}
    assert frame["full_scan"].dtype.kind == "b"


def test_read_without_sql_text() -> None:
    filename = DATA_DIRECTORY / "mariadb10.3" / "1_single_query.slow.log"

    frame = read(filename, save_sql=False)

    assert isinstance(frame, pd.DataFrame)
    assert len(frame) == 1
    assert frame.loc[0, "sqltext"] == ""


def test_read_gzip_is_equivalent_to_plain_log(tmp_path: Path) -> None:
    plain = DATA_DIRECTORY / "mariadb10.3" / "1_single_query.slow.log"
    compressed = tmp_path / "single_query.slow.log.gz"

    import gzip

    with plain.open("rb") as source, gzip.open(compressed, "wb") as target:
        target.write(source.read())

    plain_frame = read(plain)
    gzip_frame = read(compressed)

    assert isinstance(gzip_frame, pd.DataFrame)
    pd.testing.assert_frame_equal(gzip_frame, plain_frame)
