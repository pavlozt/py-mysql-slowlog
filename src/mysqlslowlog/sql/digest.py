"""Build per-call digest records from SQL statements."""

from collections.abc import Iterable

from .parser import parse_sql
from .types import QueryDigest


def build_digests(queries: Iterable[str]) -> list[QueryDigest]:
    """Group equivalent normalized statements into digest rows."""
    records: dict[tuple[str, str], QueryDigest] = {}

    for sql in queries:
        analysis = parse_sql(sql)
        key = (analysis.statement_type, analysis.normalized_sql)
        digest = records.get(key)
        if digest is None:
            records[key] = QueryDigest(
                normalized_sql=analysis.normalized_sql,
                statement_type=analysis.statement_type,
                touched_tables=analysis.touched_tables,
            )
        else:
            digest.count += 1

    return list(records.values())
