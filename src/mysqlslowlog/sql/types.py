"""Interfaces for SQL analysis and digest records."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SQLAnalysis:
    """The normalized statement and future parser metadata."""

    normalized_sql: str
    statement_type: str
    touched_tables: tuple[str, ...] = ()


@dataclass(slots=True)
class QueryDigest:
    """Aggregated record for equivalent SQL statements."""

    normalized_sql: str
    statement_type: str
    touched_tables: tuple[str, ...] = ()
    count: int = 1
