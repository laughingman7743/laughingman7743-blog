+++
title = "Running DuckDB queries on Amazon Athena with PyAthena 5.0.0"
description = "Run a parameterized DuckDB query on Amazon Athena from Python, read managed results over Arrow, and see what changes when upgrading a PyAthena 4.x application."
date = 2026-12-05T01:28:45+09:00
draft = false

[taxonomies]
tags = ["AWS", "Athena", "DuckDB", "Python", "SQLAlchemy"]
+++

I released **PyAthena 5.0.0** on December 5 (Japan time), following the December 1 public preview of Amazon Athena powered by DuckDB.
A Python application can now run DuckDB SQL on Athena with the same `connect()`, `execute()`, and `fetchone()` calls it uses for Athena engine version 3. [AWS preview announcement][preview] · [5.0.0 release notes][release]

AWS invited me to the Athena DuckDB beta as PyAthena's maintainer.
I'm grateful to [@iconara][iconara] and [@kadrach][kadrach] for working with me on PyAthena's DuckDB support ahead of the public preview.

## Running the first query

Use Python 3.11 or later and AWS credentials that can run Athena queries in a preview region, such as US West (Oregon).
When creating the workgroup in the Athena console, select **DuckDB** as the engine and keep the default managed query results.
Alongside the usual query permissions, the example uses `athena:GetWorkGroup` to discover the engine, `athena:GetQueryResults` for column metadata, and `athena:GetQueryResultStream` to read rows over Arrow.
Substitute the workgroup's name and region in the example below. [Athena workgroup setup][workgroups]

```sh
python -m pip install 'PyAthena[Arrow]==5.0.0'
```

If your application pins the AWS SDK, both `boto3` and `botocore` must allow version 1.44.17 or later. [4.x upgrade guide][upgrade]

Suppose a unit price has four decimal places.
This query needs no tables and returns both the SQL type that DuckDB assigned to the price and the value that Python reads back.

```python
from decimal import Decimal

from pyathena import connect

with connect(work_group="my-duckdb-workgroup", region_name="us-west-2") as conn:
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT typeof(price), price FROM (SELECT %(price)s AS price)",
            {"price": Decimal("1.2345")},
        )
        print(cursor.effective_engine_version)  # DuckDB
        print(cursor.fetchone())  # ('DECIMAL(5,4)', Decimal('1.2345'))
```

With the default `pyformat` parameter style, PyAthena renders the price as `CAST('1.2345' AS DECIMAL(5,4))` for DuckDB.
A plain `DECIMAL '1.2345'` literal in DuckDB has a scale of three and would round the price to `1.235`.
Passing values with `qmark` placeholders raises `NotSupportedError` because Athena DuckDB rejects Athena execution parameters. [DuckDB query parameters][parameters]

## How PyAthena chooses the engine

By default, PyAthena calls `GetWorkGroup` on the first query a DB-API connection sends to each workgroup to learn which engine will parse the SQL.
It caches a successful lookup per workgroup for the life of that connection.
Applications upgrading from 4.x also make this lookup when they continue to use Athena engine version 3.
If IAM denies the lookup, PyAthena logs a warning and assumes version 3 for that workgroup.
In the price example, Athena can still report `DuckDB` while the version 3 formatter's `DECIMAL '1.2345'` comes back as `Decimal('1.235')`. [Engine discovery][engines]

For a connection dedicated to DuckDB, pass `engine_version="DuckDB"` to `connect()`.
PyAthena then requests DuckDB on every query on that connection and skips the lookup.
To pin an existing application to version 3, use `engine_version="Athena engine version 3"`. [4.x upgrade guide][upgrade]

## Reading the result

On Athena DuckDB, the workgroup determines where Athena puts the results.
With managed results, the default cursor chooses how to read the rows using `result_fetcher="auto"`.
If PyArrow 22 or later is installed, as it is with the `Arrow` extra above, the cursor gets column metadata from `GetQueryResults` and reads rows through `GetQueryResultStream`.
Without PyArrow, the cursor pages through `GetQueryResults`.
If IAM denies the first stream request, `auto` logs a warning and uses pages for that query.
Set `result_fetcher="GetQueryResults"` to choose paging explicitly. [Result fetchers][fetchers]

If the workgroup writes results to its own S3 location, the default cursor reads pages and the Arrow, pandas, and Polars cursors can read the CSV file directly.
Set the output location on the workgroup, since passing a location to `execute(s3_staging_dir=...)` raises `ProgrammingError` on Athena DuckDB. [DuckDB result storage][results]
If a DataFrame pipeline uses `unload=True` on version 3, turn that option off on DuckDB and read the managed result or the workgroup's CSV. [UNLOAD limitation][limitations]

## Upgrading SQLAlchemy and S3 filesystem code

**SQLAlchemy.** The `awsathena+rest` dialect works with both engines and the `sqlalchemy` extra now requires SQLAlchemy 2.0.52 or later.
With automatic discovery, it looks up the engine when each new DB-API connection opens, including one opened only for reflection.
Create a new SQLAlchemy `Engine` after switching the workgroup to another engine.
The dialect now always uses `pyformat`, even if the application sets `pyathena.paramstyle = "qmark"`.
Pass plain Python values to both `text()` binds and `exec_driver_sql()` dictionaries so the driver can quote them.
For example, `sa_conn.exec_driver_sql("SELECT %(name)s LIKE 'sale%%'", {"name": "sales"})` sends `SELECT 'sales' LIKE 'sale%'` to Athena.
In `exec_driver_sql()` statements, double literal percent signs unless the statement has no parameters and runs with `execution_options={"no_parameters": True}`.
On engine version 3, the dialect now quotes reserved column names such as `trim` in generated DML, including `SELECT` and `INSERT`. [4.x upgrade guide][upgrade] · [SQLAlchemy changes][release]

**S3 filesystem.** Replace `S3FileSystem(connection=conn)` with `s3_filesystem(conn)`, imported from `pyathena.fs`.
`put_file()`, `get_file()`, and `pipe_file()` now preserve a trailing slash on the S3 key, so `put_file("local.csv", "s3://bucket/dir/")` writes the object `dir/` where 4.4.0 wrote `dir`.
`mv()` also handles a concurrent write more safely when the source has no explicit version ID.
If another writer replaces the source after the copy and its ETag changes, `mv()` preserves the replacement and raises `OSError`. [S3 filesystem guide][filesystem] · [Filesystem changes][release]

[preview]: https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/
[release]: https://github.com/pyathena-dev/PyAthena/releases/tag/v5.0.0
[iconara]: https://github.com/iconara
[kadrach]: https://github.com/kadrach
[workgroups]: https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html
[parameters]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#query-parameters
[engines]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#choosing-the-engine
[upgrade]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/upgrading.md
[fetchers]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/usage.md#result-fetchers
[results]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#query-results-on-athena-duckdb
[limitations]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#limitations
[filesystem]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/filesystem.md
