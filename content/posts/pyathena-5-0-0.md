+++
title = "Running DuckDB queries on Amazon Athena with PyAthena 5.0.0"
description = "Run your first DuckDB query on Amazon Athena from Python, read managed results over Arrow, and see what changes when upgrading a PyAthena 4.x application."
date = 2026-12-05T01:28:45+09:00
updated = 2027-01-02T18:10:25+09:00
draft = false

[taxonomies]
tags = ["AWS", "Athena", "DuckDB", "Python", "SQLAlchemy"]
+++

I released **PyAthena 5.0.0** on December 4, following the December 1 public preview of Amazon Athena powered by DuckDB.
A Python application can now run DuckDB SQL on Athena with the same `connect()`, `execute()`, and `fetchone()` calls it uses for Athena engine version 3. [AWS preview announcement][preview] · [5.0.0 release notes][release]

AWS invited me to the Athena DuckDB beta as PyAthena's maintainer.
I'm grateful to [@iconara][iconara] and [@kadrach][kadrach] for working with me on PyAthena's DuckDB support ahead of the public preview.

## Running the first query

Use Python 3.11 or later and AWS credentials that can run Athena queries in a preview region, such as US West (Oregon).
When creating the workgroup in the Athena console, select **DuckDB** as the engine and keep the default managed query results.
Alongside the usual query permissions, the example below uses `athena:GetWorkGroup` to discover the engine, `athena:GetQueryResults` for column metadata, and `athena:GetQueryResultStream` to read rows over Arrow. [Athena workgroup setup][workgroups]

Install PyAthena with the `Arrow` extra.
If your application pins the AWS SDK, both `boto3` and `botocore` must allow version 1.44.17 or later. [4.x upgrade guide][upgrade]

```sh
python -m pip install 'PyAthena[Arrow]==5.0.0'
```

You can check the workgroup before creating any tables.
Run `SELECT 1` with your workgroup name and region, then look for `DuckDB` in the output.

```python
from pyathena import connect

with connect(work_group="my-duckdb-workgroup", region_name="us-west-2") as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1")
        print(cursor.effective_engine_version)  # DuckDB
        print(cursor.fetchone())  # (1,)
```

## How PyAthena chooses the engine

`cursor.effective_engine_version` tells you which engine ran the query.
PyAthena also needs the engine name before it sends a query so it can format Python parameters for that engine's SQL dialect.
By default, PyAthena calls `GetWorkGroup` on the first query a DB-API connection sends to each workgroup and caches a successful lookup for the life of that connection.
Applications upgrading from 4.x also make this lookup when they continue to use Athena engine version 3. [Engine discovery][engines]

If IAM denies `GetWorkGroup`, PyAthena logs a warning and uses the version 3 formatter for that workgroup.
The first example can still print `DuckDB` and `(1,)` because Athena reports the engine that ran the query and `SELECT 1` has no parameters to format.
The price example in the next section shows how that fallback can cause DuckDB to round a decimal parameter.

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

Run the same unit-price query once per fetcher in your DuckDB workgroup with managed results.
Compare each printed row with the input `Decimal("1.2345")` to see whether the fourth decimal place survived parameter formatting.
The second run explicitly requests the stream, so it needs the `athena:GetQueryResultStream` permission.

```python
from decimal import Decimal

from pyathena import connect

with connect(work_group="my-duckdb-workgroup", region_name="us-west-2") as conn:
    with conn.cursor() as cursor:
        for fetcher in ("GetQueryResults", "GetQueryResultStream"):
            cursor.execute(
                "SELECT %(price)s AS price",
                {"price": Decimal("1.2345")},
                result_fetcher=fetcher,
            )
            print(fetcher, cursor.fetchone())
```

With the default `pyformat` style, the DuckDB formatter writes the price as `CAST('1.2345' AS DECIMAL(5,4))`.[^qmark]
Both calls to `fetchone()` then return `(Decimal('1.2345'),)`.
If a denied `GetWorkGroup` lookup makes PyAthena use the version 3 formatter, it sends `DECIMAL '1.2345'` and DuckDB rounds the price to `1.235` before either fetcher reads it. [DuckDB query parameters][parameters]

### Where the two result fetchers differ

With the default cursor and converters in PyAthena 5.0.0, the two fetchers return the same Python value for most scalar results.
The documented scalar exceptions are some large whole numbers stored as `FLOAT` and `INTERVAL` values with a very large time component.
Nested values can also have different Python types because the stream carries element types and the paged reader parses text. [Stream conversion][stream] · [DuckDB result types][types]

I ran these `SELECT` expressions on Athena DuckDB in `us-west-2` with managed query results, once per fetcher.
Each result column shows the Python value the default cursor returned for the expression, or the exception it raised while reading the result.

| DuckDB expression | `GetQueryResults` (pages) | `GetQueryResultStream` (Arrow) |
| --- | --- | --- |
| `34501912::FLOAT` | `34501912.0` | `34501910.0` |
| `INTERVAL '3000000 hours'` | `'-2124095:34:33.709551'` | raises `DataError` |
| `[1.20::DECIMAL(3,2)]` | `[1.2]` | `[Decimal('1.20')]` |
| `MAP {1: 42}` | `{'1': '42'}` | `{1: 42}` |
| `{'n': 42}` | `{'n': '42'}` | `{'n': 42}` |

The `FLOAT` difference occurs for some whole numbers between about 30 million and 60 billion in magnitude.
In this example, the paged result gives the exact eight-digit value.
The stream converter uses `3.450191e7`, which has seven significant digits and rounds to the same 32-bit `FLOAT`.

For `INTERVAL`, Arrow stores the time component as a signed 64-bit count of nanoseconds, which covers about 2.56 million hours in either direction.
I ran the 3,000,000-hour interval in its own query, and Athena reported that it succeeded.
When PyAthena read the stream during `execute()`, it raised `DataError` because the wrapped count was no longer a whole number of microseconds.
The exception suggests `GetQueryResults`, which returned the negative duration shown in the table.

Near nonzero multiples of about 640.5 million hours, a wrapped count can still represent whole microseconds, so the stream converter can miss the overflow. [Stream conversion][stream]
For `INTERVAL '2305843009213693952 microseconds'` (2⁶¹ microseconds), both fetchers returned `'00:00:00'`.

To preserve these values as text, cast the interval to `VARCHAR` in the query, as in `CAST(INTERVAL '3000000 hours' AS VARCHAR)`.
Both fetchers returned `'3000000:00:00'` for the first interval and `'640511947:00:13.693952'` for the second when I cast each one to text.

When reading the stream, the Arrow, pandas, and Polars cursors use their own column conversions for tables and DataFrames. [Table and DataFrame result types][frames]

### Workgroups with S3 output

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

## Measuring result retrieval {#future-work}

When I released 5.0.0, I planned to measure how long each PyAthena cursor took to read results from Athena DuckDB.
For managed results, I wanted to compare streaming with `GetQueryResultStream` and paging with `GetQueryResults`.
The main run during the preview used only [the Arrow stream](@/posts/pyathena-5-1-0.md#reading-managed-results-over-arrow) for the default cursor, so it didn't compare the two fetchers.

[^qmark]: When I released PyAthena 5.0.0, Athena DuckDB rejected execution parameters and passing values with `qmark` placeholders raised `NotSupportedError`.
    Athena DuckDB now accepts execution parameters, and [PyAthena 5.1.0](@/posts/pyathena-5-1-0.md) supports them.

[preview]: https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/
[release]: https://github.com/pyathena-dev/PyAthena/releases/tag/v5.0.0
[iconara]: https://github.com/iconara
[kadrach]: https://github.com/kadrach
[workgroups]: https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html
[parameters]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#query-parameters
[engines]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#choosing-the-engine
[upgrade]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/upgrading.md
[fetchers]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/usage.md#result-fetchers
[stream]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/usage.md#getqueryresultstream
[types]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#result-types
[frames]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/api/converters.rst#result-stream-frames
[results]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#query-results-on-athena-duckdb
[limitations]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/duckdb.md#limitations
[filesystem]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/filesystem.md
