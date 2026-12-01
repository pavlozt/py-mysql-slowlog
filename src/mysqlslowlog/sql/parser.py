"""Minimal SQL classification, designed to be replaceable by a parser."""

import re

from .types import SQLAnalysis

_STATEMENT_TYPES = {"select", "insert", "update", "delete", "replace"}


def _statement_keyword(sql: str) -> str:
    match = re.match(r"([A-Za-z]+)\b", sql)
    if match is None:
        return ""

    keyword = match.group(1).casefold()
    if keyword != "with":
        return keyword

    # Skip CTE bodies and find the main statement at parenthesis depth zero.
    depth = 0
    for token in re.finditer(r"\(|\)|[A-Za-z]+", sql[match.end():]):
        value = token.group(0)
        if value == "(":
            depth += 1
        elif value == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and value.casefold() in _STATEMENT_TYPES:
            return value.casefold()
    return "other"


def parse_sql(sql: str) -> SQLAnalysis:
    """Normalize whitespace and classify the leading SQL operation.

    This is intentionally a small classifier, not a SQL grammar. CTE handling
    only identifies the main operation after balanced CTE parentheses.
    """
    if not isinstance(sql, str):
        raise TypeError("sql must be a string")

    normalized_sql = " ".join(sql.split())
    if not normalized_sql:
        raise ValueError("sql must not be empty")

    keyword = _statement_keyword(normalized_sql)
    statement_type = keyword if keyword in _STATEMENT_TYPES else "other"
    return SQLAnalysis(normalized_sql=normalized_sql, statement_type=statement_type)
