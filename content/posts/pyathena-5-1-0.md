+++
title = "Using query parameters on Athena DuckDB with PyAthena 5.1.0"
description = "Run a saved monthly sales report on Athena DuckDB from Python. Change the dates and keep the SQL, including its question marks and LIKE pattern, intact."
date = 2027-01-02T18:10:25+09:00
draft = false

[taxonomies]
tags = ["AWS", "Athena", "DuckDB", "Python", "S3"]
+++

I released **PyAthena 5.1.0** on January 2, 2027.
If a saved Athena DuckDB report already uses `?` for its date range, you can now run that SQL unchanged from Python.
Athena DuckDB accepts execution parameters, and PyAthena 5.1.0 supports them with `paramstyle="qmark"`.
Passing values this way raised `NotSupportedError` in [PyAthena 5.0][previous]. [Release notes][release]

[Amazon Athena powered by DuckDB][preview] is still in preview.
If you're trying PyAthena for the first time, I'd start with a DuckDB workgroup and managed query results.
Athena takes care of storing the results, and the default PyAthena cursor can read them over Apache Arrow.
The application can use `execute()` and `fetchone()` without setting up an S3 bucket for query results.

## Running the same sales report for two months

Suppose a monthly report counts orders and totals sales for coupons whose codes start with `WINTER`.
The SQL file contains both `LIKE 'WINTER%'` and two `?` placeholders.
With `qmark`, I can keep the percent sign and the placeholders exactly as they are and pass a different pair of dates for each month.

Use Python 3.11 or later and install the `Arrow` extra for reading the result stream.

```sh
python -m pip install 'PyAthena[Arrow]==5.1.0'
```

Choose **DuckDB** when [creating the workgroup][workgroups] and keep the default managed query results.
Replace the workgroup name and region below with your own.
In addition to the usual permissions to run a query, the example uses `athena:GetWorkGroup` to discover the engine, `athena:GetQueryResults` for column metadata and `athena:GetQueryResultStream` for the rows.

The `WITH` clause supplies four sample orders so you can run the report without creating a table.
Each date range includes the first day of the month and excludes the first day of the next.

```python
from pyathena import connect

query = """
WITH orders(order_id, coupon, amount, order_date) AS (
    VALUES
        (1, 'WINTER10', 120.50, DATE '2026-11-28'),
        (2, 'WINTER20', 80.00, DATE '2026-12-03'),
        (3, 'WELCOME', 45.25, DATE '2026-12-05'),
        (4, 'WINTER10', 60.00, DATE '2026-12-20')
)
SELECT count(*) AS orders, sum(amount) AS total
FROM orders
WHERE coupon LIKE 'WINTER%'
  AND order_date >= ? AND order_date < ?
"""

months = [
    ["DATE '2026-11-01'", "DATE '2026-12-01'"],
    ["DATE '2026-12-01'", "DATE '2027-01-01'"],
]
with connect(work_group="my-duckdb-workgroup", region_name="us-west-2") as conn:
    with conn.cursor() as cursor:
        for month in months:
            cursor.execute(query, month, paramstyle="qmark")
            print(cursor.fetchone())
```

I ran the report on Athena DuckDB in `us-west-2`.
November had one matching order.
The December run skipped the `WELCOME` coupon, leaving the orders for 80.00 and 60.00.

```text
(1, Decimal('120.50'))
(2, Decimal('140.00'))
```

PyAthena sends the query text unchanged and passes each month's list separately as `ExecutionParameters`.
Each Python string in the list contains the SQL text of one constant.

| Value | Python string for `qmark` |
| --- | --- |
| Text | `"'O''Brien'"` |
| Number | `"10"` |
| Date | `"DATE '2026-11-01'"` |
| NULL | `"NULL"` |

If you're moving a query from Athena engine version 3, check for `ORDER BY ?` and `GROUP BY ?`.
Version 3 treats the placeholder as a value, while Athena DuckDB rejects a placeholder that makes up an entire ordering or grouping item. [Athena execution parameters][execution-parameters]

### When to let PyAthena quote Python values

If a customer types `O'Brien` into a search box, I use the default `pyformat` style.
With `WHERE customer = %(name)s` and `{"name": "O'Brien"}`, PyAthena quotes the name and doubles the apostrophe to produce `WHERE customer = 'O''Brien'`.
Setting `paramstyle="qmark"` on an earlier `execute()` applies to [that call alone][parameters].

With a `pyformat` parameter dictionary, PyAthena also interprets percent signs in the SQL text.
In the report, replacing just the two question marks with `%(start)s` and `%(end)s` leaves `'WINTER%'` in the format string, which raises `ValueError` before PyAthena submits the query.
Write `LIKE 'WINTER%%'` in the Python query string so Athena receives `LIKE 'WINTER%'`.

## Reading managed results over Arrow

For Python rows, I'd keep the default cursor and leave `result_fetcher="auto"`.
With managed results on DuckDB and PyArrow 22 or later, as installed above, PyAthena reads the rows from `GetQueryResultStream` and converts them to Python tuples.
The cursor reads the first Arrow batch during `execute()` and reads more batches as you fetch rows.

If Athena returns `AccessDeniedException` on the first stream request, `auto` logs a warning and reads that query's rows in pages with `GetQueryResults`.
Without PyArrow it goes straight to paging. [Result fetchers][fetchers]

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
In 5.1.0, the trailing slash in `exports/` tells `find()` that it has listed the whole directory.
It caches the listing and discards the stale lookup.

If all you need is the current size of `orders.csv`, use `fs.info(key, refresh=True).size` to ask S3 directly.
Cached entries have no expiry by default, so another client's write alone won't update them. [S3 listing cache][listing-cache]

## Migrating Athena Spark applications

If you use `SparkCursor`, `AsyncSparkCursor` or `AioSparkCursor`, plan to migrate before **April 1, 2027**.
On that date, PySpark engine version 3 reaches end of life and its workgroups can no longer run sessions or calculations.
Athena engine version 3 for SQL queries is unaffected by this deadline.

The three cursors in 5.1.0 rely on Athena's Calculation APIs, which Apache Spark version 3.5 workgroups don't support.
AWS describes how to move applications to Spark Connect in its [migration guide][migration].
I plan to add [an API for Apache Spark 3.5][spark-issue] in PyAthena 5.2.0.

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
