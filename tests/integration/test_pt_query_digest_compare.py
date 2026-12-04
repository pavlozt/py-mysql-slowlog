"""Compare parsed fixture characteristics with the expected values."""

from pathlib import Path

import pandas as pd
import pytest

from mysqlslowlog import read


DATA_DIRECTORY = Path(__file__).parent / "data"

# Add fixture paths and their expected (row count, minimum timestamp, maximum timestamp).
# this data verified by pt-query-digest tool
EXPECTED_FIXTURES: dict[Path, tuple[int, pd.Timestamp, pd.Timestamp]] = {
    DATA_DIRECTORY / "oraclemysql8.0" / "1_100lines.slow.log": (
        12,
        pd.Timestamp("2026-11-28 21:05:44.287256"),
        pd.Timestamp("2026-11-28 21:27:09.773059"),
    ),
    DATA_DIRECTORY / "oraclemysql8.0" / "2_1k_lines.log.gz": (
        10,
        pd.Timestamp("2026-11-27T21:06:53"),
        pd.Timestamp("2026-11-27T21:30:46"),
    ),

    DATA_DIRECTORY / "mariadb10.1" / "3lines.slow.log": (
        3,
        pd.Timestamp("2026-11-29 20:00:03"),
        pd.Timestamp("2026-11-29 20:01:02"),
    ),


    DATA_DIRECTORY / "mariadb10.3" / "1_single_query.slow.log": (
        1,
        pd.Timestamp("2022-07-16 00:00:02"),
        pd.Timestamp("2022-07-16 00:00:02"),
    ),

    DATA_DIRECTORY / "mariadb10.3" / "2_mini.slow.log": (
        4,
        pd.Timestamp("2022-07-14 00:00:10"),
        pd.Timestamp("2022-07-14 00:05:10"),
    ),

    DATA_DIRECTORY / "mariadb10.3" / "3_mini.slow.log": (
        3,
        pd.Timestamp("2022-07-14 00:00:10"),
        pd.Timestamp("2022-07-14 00:01:16"),
    ),
    DATA_DIRECTORY / "mariadb10.3" / "4_bigger.slow.log.gz": (
        19,
        pd.Timestamp("2022-07-16 00:00:02"),
        pd.Timestamp("2022-07-16 11:49:50"),
    ),
    DATA_DIRECTORY / "mariadb10.11" / "1_norestart.log": (
        6,
        pd.Timestamp("2026-12-01 05:10:02"),
        pd.Timestamp("2026-12-01 09:01:01"),
    ),

    # pt-query-digest does not detect server reboot
    #DATA_DIRECTORY / "mariadb10.11" / "2_restart.log": (
    #    6,
    #    pd.Timestamp("2026-12-01 05:10:02"),
    #    pd.Timestamp("2026-12-01 08:59:22"),
    #),
 
 



}


@pytest.mark.parametrize(
    ("filename", "expected_len", "expected_min", "expected_max"),
    [
        (filename, expected[0], expected[1], expected[2])
        for filename, expected in EXPECTED_FIXTURES.items()
    ],
    ids=lambda value: value.name if isinstance(value, Path) else None,
)
def test_fixture_query_digest_characteristics(
    filename: Path,
    expected_len: int,
    expected_min: pd.Timestamp,
    expected_max: pd.Timestamp,
) -> None:
    frame = read(filename, save_sql=True)

    assert len(frame) == expected_len
    timestamps = frame["timestamp"].dt.floor("s")
    # not exactly match. rounding down to 1s
    assert timestamps.min() == expected_min.floor("s")
    assert timestamps.max() == expected_max.floor("s")
