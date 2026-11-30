# MysqlSlowLog

Transform MySQL slow query logs into actionable pandas data - find the costliest queries, explore latency patterns, and visualize database bottlenecks with statistical precision.

[![Tests](https://github.com/pavlozt/py-mysql-slowlog/actions/workflows/tests.yaml/badge.svg)](https://github.com/pavlozt/py-mysql-slowlog/actions/workflows/tests.yaml)
[![Coverage (Python 3.11)](https://codecov.io/gh/pavlozt/py-mysql-slowlog/branch/master/graph/badge.svg)](https://codecov.io/gh/pavlozt/py-mysql-slowlog/coverage)

## Usage

Download a log file from the server and use it as a `DataFrame`:

```python
import mysqlslowlog

df = mysqlslowlog.read(
    'tests/integration/data/mariadb10.3/4_bigger.slow.log.gz',
    save_sql=False,
)

# Queries that took longer than 1 second and examined more than 100,000 rows
bigq = df.loc[(df["query_time"] > 1) & (df["rows_examined"] > 100_000)]
print(bigq.head(3))

# 95th percentile of query times for queries that used a temporary table on disk
disk_tmp = df.loc[df["tmp_table_on_disk"]]
p95 = disk_tmp["query_time"].quantile(0.95)
print(f"p95 query_time: {p95:.3f}")
```

## Other examples


- [Disk sort investigation](examples/bytesort_investigation_example.ipynb) — analysis of disk sorting and temporary table usage.


## Installation

### Install a local copy of the package

From the root directory of the cloned project, run:

```bash
python -m pip install .
```

This command installs the package into the environment associated with the currently used `python` executable.

### Install directly from Git

```bash
python -m pip install "git+https://github.com/pavlozt/py-mysql-slowlog.git"
```

## Development and testing

Python 3.11+ is required. Create and activate a virtual environment, then install the project and development dependencies:

```bash
python -m venv .venv
source .venv/bin/activate  
python -m pip install -e '.[dev]'
```

Run all unit and integration tests:

```bash
python -m pytest
```

Run a single test by name:

```bash
python -m pytest tests/unit/test_package.py::test_package_exports_sql_api
```

Or all tests from one file:

```bash
python -m pytest tests/unit/test_package.py
```

## Coverage tests

To measure test coverage for the `mysqlslowlog` package, run from the repository root:

```bash
python -m pytest --cov=mysqlslowlog --cov-branch --cov-report=term-missing
```

## Manual tests with private data

Large or private slow log files should not be added to Git. Place `.log` and/or `.gz` files in `sensivite_data_test/data/` on your computer. This directory is listed in `.gitignore`.

Run these tests separately:

```bash
python -m pytest sensivite_data_test/test_file_processing.py -v
```
