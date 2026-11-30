"""Tests for SQL digest aggregation."""

from mysqlslowlog import build_digests


def test_build_digests_groups_equivalent_whitespace() -> None:
    digests = build_digests(["SELECT id FROM users", "  SELECT   id\nFROM users  "])

    assert len(digests) == 1
    assert digests[0].statement_type == "select"
    assert digests[0].normalized_sql == "SELECT id FROM users"
    assert digests[0].count == 2


def test_build_digests_creates_separate_rows_for_distinct_queries() -> None:
    digests = build_digests(
        [
            "SELECT id FROM users",
            "UPDATE users SET active = 1",
            "DELETE FROM users WHERE id = 1",
        ]
    )

    assert [digest.statement_type for digest in digests] == ["select", "update", "delete"]
    assert [digest.count for digest in digests] == [1, 1, 1]


def test_build_digests_accounting_is_local_to_each_call() -> None:
    query = "UPDATE users SET active = 1"

    first = build_digests([query, query])
    second = build_digests([query])

    assert first[0].count == 2
    assert second[0].count == 1
