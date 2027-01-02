+++
title = "Using query parameters on Athena DuckDB with PyAthena 5.1.0"
description = "Pass strings, numbers, dates and NULL to an Athena DuckDB query from Python, read the result over Arrow, and see when PyAthena refreshes cached S3 metadata."
date = 2027-01-02T18:10:25+09:00
draft = false

[taxonomies]
tags = ["AWS", "Athena", "DuckDB", "Python", "S3"]
+++

I released **PyAthena 5.1.0** on January 2, 2027.
In a footnote to the [5.0.0 article][previous], I mentioned that passing values for `?` placeholders on Athena DuckDB raised `NotSupportedError`.
Athena DuckDB now accepts execution parameters, and PyAthena 5.1.0 supports them with `paramstyle="qmark"`. [Release notes][release]

[Amazon Athena powered by DuckDB][preview] is still in preview.
If you're trying PyAthena for the first time, I'd start with a DuckDB workgroup and managed query results.
Athena takes care of storing the results, and the default PyAthena cursor can read them over Apache Arrow.
The application can use `execute()` and `fetchone()` without setting up an S3 bucket for query results.

## Passing order details to DuckDB

Suppose O'Brien ordered ten items, and the order has a ship date but no tracking number yet.
Before inserting the order, you can check how DuckDB interprets each value by selecting the parameters themselves.
This works without creating a table.

Use Python 3.11 or later and install the `Arrow` extra for reading the result stream.

```sh
python -m pip install 'PyAthena[Arrow]==5.1.0'
```

Choose **DuckDB** when [creating the workgroup][workgroups] and keep the default managed query results.
Replace the workgroup name and region below with your own.
In addition to the usual permissions to run a query, the example uses `athena:GetWorkGroup` to discover the engine, `athena:GetQueryResults` for column metadata and `athena:GetQueryResultStream` for the rows.

```python
from pyathena import connect

with connect(work_group="my-duckdb-workgroup", region_name="us-west-2") as conn:
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT ? AS customer, ? AS quantity, ? AS ship_date, ? AS tracking_number",
            ["'O''Brien'", "10", "DATE '2026-10-01'", "NULL"],
            paramstyle="qmark",
        )
        print(cursor.effective_engine_version)
        print(cursor.fetchone())
```

The first line identifies the engine that ran the query.
The second shows how the default cursor returns the four values in a Python tuple.

```text
DuckDB
("O'Brien", 10, datetime.date(2026, 10, 1), None)
```

With `qmark`, PyAthena sends the SQL with the question marks in place and passes the list separately as `ExecutionParameters` to Athena.
Each Python string in the list contains the SQL text of one constant. [Athena execution parameters][execution-parameters]

In `"'O''Brien'"`, the double quotes delimit the Python string.
DuckDB receives `'O''Brien'`, where the outer single quotes delimit the SQL string and the two in the middle spell one apostrophe.
The SQL types also explain why `"10"` comes back as an integer, `"DATE '2026-10-01'"` as a `datetime.date` and `"NULL"` as `None`.
For the four letters NULL, pass `"'NULL'"`.

### When the values already come from Python

If the customer name comes from a Python variable, I use the default `pyformat` style and let PyAthena quote it.
Inside the `with conn.cursor()` block above, both of these calls return the same name.

```python
customer = "O'Brien"
cursor.execute("SELECT %(name)s AS customer", {"name": customer})
print(cursor.fetchone())  # ("O'Brien",)

cursor.execute("SELECT ? AS customer", ["'O''Brien'"], paramstyle="qmark")
print(cursor.fetchone())  # ("O'Brien",)
```

The first call sends `SELECT 'O''Brien' AS customer` as the query text.
The second keeps the query text fixed, which is useful when an application already has SQL written with `?` placeholders.
Setting `paramstyle` on `execute()` applies to [that call alone][parameters].

## Reading managed results over Arrow

For Python rows, I'd keep the default cursor and leave `result_fetcher="auto"`.
With managed results on DuckDB and PyArrow 22 or later, as installed above, PyAthena reads the rows from `GetQueryResultStream` and converts them to Python tuples.
The cursor reads the first Arrow batch during `execute()` and reads more batches as you fetch rows.
During the DuckDB preview, I also measured how long the default cursor took to read completed query results from the Arrow stream.

If Athena returns `AccessDeniedException` on the first stream request, `auto` logs a warning and reads that query's rows in pages with `GetQueryResults`.
Without PyArrow it goes straight to paging.
Either way, the first line of the example can still say `DuckDB` because it identifies the SQL engine. [Result fetchers][fetchers]

## When an S3 export changes size

If a job writes its own exports to S3, PyAthena's S3 filesystem can list those files and look up their sizes.
Suppose the filesystem starts with an empty cache and the first lookup finds a 1,200-byte file.
Before the directory listing, the export job replaces it with a 1,800-byte file using a separate S3 client.

```python
from pyathena.filesystem.s3 import S3FileSystem

key = "example-bucket/exports/orders.csv"
with S3FileSystem() as fs:
    print(fs.info(key).size)  # 1200
    # The export job replaces orders.csv here.
    files = fs.find("s3://example-bucket", prefix="exports/", detail=True)
    print(files[key].size)  # 1800
    print(fs.info(key).size)  # 1800 in 5.1.0
```

In 5.0.1, the last `info()` could still return 1,200 bytes from the cache.
The trailing slash in `exports/` matters because the listing covers the entire directory.
In 5.1.0, `find()` caches that listing for `exports` and discards the old lookup that disagrees with it.
A prefix such as `exports/ord` covers only part of the directory, so that lookup can still return 1,200 bytes after a partial listing.

If all you need is the current size of `orders.csv`, use `fs.info(key, refresh=True).size` to ask S3 directly.
Cached entries have no expiry by default, so another client's write alone won't update them. [S3 listing cache][listing-cache]

## Migrating Athena Spark applications

If you use `SparkCursor`, `AsyncSparkCursor` or `AioSparkCursor`, plan to migrate before **April 1, 2027**.
On that date, PySpark engine version 3 reaches end of life and its workgroups can no longer run sessions or calculations.
Athena engine version 3 for SQL queries is unaffected by this deadline.

The three cursors in 5.1.0 rely on Athena's Calculation APIs, which Apache Spark version 3.5 workgroups don't support.
AWS describes how to move applications to Spark Connect in its [migration guide][migration].
I'm tracking PyAthena support for Apache Spark 3.5 in [issue #1301][spark-issue].

[previous]: @/posts/pyathena-5-0-0.md
[release]: https://github.com/pyathena-dev/PyAthena/releases/tag/v5.1.0
[preview]: https://aws.amazon.com/athena/
[workgroups]: https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html
[execution-parameters]: https://docs.aws.amazon.com/athena/latest/ug/duckdb-parameterized-queries.html
[parameters]: https://github.com/pyathena-dev/PyAthena/blob/v5.1.0/docs/usage.md#use-parameterized-queries
[fetchers]: https://github.com/pyathena-dev/PyAthena/blob/v5.1.0/docs/usage.md#result-fetchers
[listing-cache]: https://github.com/pyathena-dev/PyAthena/blob/v5.1.0/docs/filesystem.md#listing-cache
[migration]: https://docs.aws.amazon.com/athena/latest/ug/notebooks-spark-migration-v3-to-v35.html
[spark-issue]: https://github.com/pyathena-dev/PyAthena/issues/1301
