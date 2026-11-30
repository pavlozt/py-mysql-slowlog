"""Tests for SQL parsing input boundaries."""

import pytest

from mysqlslowlog import parse_sql


def test_parse_sql_rejects_empty_input() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        parse_sql(" \n ")


def test_parse_sql_rejects_non_string_input() -> None:
    with pytest.raises(TypeError, match="must be a string"):
        parse_sql(None)  # type: ignore[arg-type]
