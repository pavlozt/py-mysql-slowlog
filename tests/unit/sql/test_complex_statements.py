"""Regression cases for less-obvious SQL statement shapes."""

import pytest

from mysqlslowlog import parse_sql


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT NOW() FROM DUAL",
        "SELECT id FROM users WHERE team_id IN (SELECT id FROM teams)",
        "SELECT id FROM current_users UNION SELECT id FROM archived_users",
        "WITH recent AS (SELECT id FROM events) SELECT id FROM recent",
        (
            "SELECT id, LAG(value) OVER (PARTITION BY group_id ORDER BY created_at) "
            "FROM measurements"
        ),
    ],
)
def test_select_variants_remain_select_statements(sql: str) -> None:
    analysis = parse_sql(sql)

    assert analysis.statement_type == "select"
    assert analysis.normalized_sql == sql


@pytest.mark.parametrize(
    ("sql", "expected_type"),
    [
        ("WITH first_set AS (SELECT id FROM a), second_set AS (SELECT id FROM b) SELECT id FROM first_set", "select"),
        ("WITH recent AS (WITH nested AS (SELECT id FROM events) SELECT id FROM nested) UPDATE users SET active = 1", "update"),
        ("WITH recent AS (SELECT id FROM events) DELETE FROM users WHERE id = 1", "delete"),
        ("WITH recent AS (SELECT id FROM events) REPLACE INTO users (id) VALUES (1)", "replace"),
    ],
)
def test_with_clause_variants(sql: str, expected_type: str) -> None:
    assert parse_sql(sql).statement_type == expected_type


def test_drop_table_is_classified_as_other() -> None:
    assert parse_sql("DROP TABLE users").statement_type == "other"
