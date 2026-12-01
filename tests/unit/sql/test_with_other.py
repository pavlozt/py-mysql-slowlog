"""Tests for classifying an incomplete WITH statement as other."""

from mysqlslowlog import parse_sql


def test_parse_sql_with_without_supported_main_statement_is_other() -> None:
    assert parse_sql("WITH recent AS (SELECT id FROM events)").statement_type == "other"
