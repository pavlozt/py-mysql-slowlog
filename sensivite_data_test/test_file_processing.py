"""Manual integration tests for private, large slow-log fixtures."""

import gzip
import shutil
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
COLUMNS = [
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
PLAIN_FILES = [path for path in SAMPLE_FILES if path.suffix.casefold() == ".log"]


def test_private_fixtures_are_present() -> None:
    assert DATA_DIRECTORY.is_dir(), f"Create {DATA_DIRECTORY} and add private slow-log files"
    assert SAMPLE_FILES, f"No .log or .gz files found under {DATA_DIRECTORY}"


@pytest.mark.parametrize(
    "filename",
    SAMPLE_FILES,
    ids=lambda path: str(path.relative_to(DATA_DIRECTORY)),
)
def test_read_all_sample_files(filename: Path) -> None:
    frame = read(filename, save_sql=True)

    assert isinstance(frame, pd.DataFrame)
    assert list(frame.columns) == COLUMNS

    assert len(frame) >= 1
    assert pd.api.types.is_datetime64_any_dtype(frame["timestamp"].dtype)
    assert pd.api.types.is_float_dtype(frame["query_time"].dtype)
    assert pd.api.types.is_integer_dtype(frame["rows_sent"].dtype)
    assert pd.api.types.is_bool_dtype(frame["full_scan"].dtype)

@pytest.mark.parametrize(
    "filename",
    SAMPLE_FILES,
    ids=lambda path: str(path.relative_to(DATA_DIRECTORY)),
)
def test_read_without_sql_text(filename: Path) -> None:
    frame = read(filename, save_sql=False)

    assert isinstance(frame, pd.DataFrame)
    assert len(frame) >= 1
    assert frame["sqltext"].eq("").all()


