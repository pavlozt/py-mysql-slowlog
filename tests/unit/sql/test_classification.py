"""Tests for SQL statement classification and basic normalization."""

import pytest

from mysqlslowlog import parse_sql


@pytest.mark.parametrize(
    ("sql", "expected_type"),
    [
        ("SELECT id FROM users", "select"),
        ("INSERT INTO users (id) VALUES (1)", "insert"),
        ("UPDATE users SET active = 1", "update"),
        ("DELETE FROM users WHERE id = 1", "delete"),
        ("REPLACE INTO users (id) VALUES (1)", "replace"),
        ("SET timestamp = 123", "other"),
        ("USE app", "other"),
        ("DROP TABLE users", "other"),
    ],
)
def test_parse_sql_classifies_statement(sql: str, expected_type: str) -> None:
    analysis = parse_sql(sql)

    assert analysis.statement_type == expected_type
    assert analysis.normalized_sql == sql
    assert analysis.touched_tables == ()


def test_parse_sql_normalizes_whitespace_and_keyword_case() -> None:
    analysis = parse_sql("  select\n  id   FROM users; ")

    assert analysis.statement_type == "select"
    assert analysis.normalized_sql == "select id FROM users;"


@pytest.mark.parametrize(
    "keyword",
    ["select", "SELECT", "SeLeCt", "sElEcT"],
)
def test_parse_sql_classification_ignores_keyword_case(keyword: str) -> None:
    assert parse_sql(f"{keyword} 1").statement_type == "select"


@pytest.mark.parametrize(
    ("sql", "expected_type"),
    [
        ("/* leading comment */ SELECT 1", "other"),
        ("WITH recent AS (SELECT id FROM events) UPDATE users SET active = 1", "update"),
        ("WITH first_set AS (SELECT 1), second_set AS (DELETE FROM old) SELECT * FROM second_set", "select"),
        ("WITH changed AS (UPDATE users SET active = 1) SELECT * FROM changed", "select"),
        ("WITH changed AS (UPDATE users SET active = 1) DELETE FROM users", "delete"),
        ("WITH recent AS (SELECT id FROM events) INSERT INTO archive SELECT id FROM recent", "insert"),
        ("SELECT 'WITH UPDATE DELETE' AS text", "select"),
        ("SELECT 1 /* UPDATE users */", "select"),
    ],
)
def test_parse_sql_edge_cases(sql: str, expected_type: str) -> None:
    assert parse_sql(sql).statement_type == expected_type


def test_parse_sql_rejects_empty_input() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        parse_sql(" \n ")


def test_parse_sql_rejects_non_string_input() -> None:
    with pytest.raises(TypeError, match="must be a string"):
        parse_sql(None)  # type: ignore[arg-type]
