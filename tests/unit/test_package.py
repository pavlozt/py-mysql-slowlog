"""Smoke tests for the public package API."""

import mysqlslowlog


def test_package_exports_sql_api() -> None:
    assert callable(mysqlslowlog.parse_sql)
    assert callable(mysqlslowlog.build_digests)
