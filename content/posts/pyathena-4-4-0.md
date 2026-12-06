+++
title = "Registering Parquet exports in Athena with SQLAlchemy and PyAthena 4.4.0"
description = "Use one SQLAlchemy table definition to register each shop’s Parquet export in its own Athena database and check which S3 prefix each table reads."
date = 2026-12-01T23:41:37+09:00
updated = 2026-12-06T03:22:55Z
draft = false

[taxonomies]
tags = ["AWS", "Athena", "Python", "SQLAlchemy"]
+++

I released **PyAthena 4.4.0** on November 30, 2026 (UTC).
If you use SQLAlchemy to create Athena tables, you can now reuse one table definition across databases with `schema_translate_map`.
PyAthena uses the selected database in both the table name and the default S3 path for its data. [4.4.0 release notes][release]

## Registering one events table per shop

Suppose two shops export events with the same Parquet schema.
The north shop writes to `s3://example-bucket/warehouse/north/events/`, and the south shop writes to `s3://example-bucket/warehouse/south/events/`.
When you onboard a shop, you want its analysts to be able to query the exports through `north.events` or `south.events`.
An Athena external table registers the S3 prefix in the AWS Glue Data Catalog.
Later exports under that prefix are available to query without copying the files or registering the table again. [Athena table locations][athena-locations]

The example assumes that the `north` and `south` databases already exist and that the exports contain a 64-bit integer `event_id` and a string `event_type`.
To run it, configure your usual AWS credentials and replace the bucket, region and workgroup in the URL with your own.
Use an Athena engine version 3 workgroup for this example.

The `sqlalchemy` and `aiosqlalchemy` extras now require SQLAlchemy 2.0.44 or later.
I used these versions for the example.

```sh
python -m pip install "PyAthena[sqlalchemy]==4.4.0" "SQLAlchemy==2.0.58"
```

```python
from sqlalchemy import BigInteger, Column, MetaData, String, Table, create_engine, inspect

engine = create_engine(
    "awsathena+rest://athena.us-west-2.amazonaws.com/default"
    "?work_group=reporting"
    "&location=s3://example-bucket/warehouse/"
    "&s3_staging_dir=s3://example-bucket/query-results/"
)
events = Table(
    "events",
    MetaData(),
    Column("event_id", BigInteger),
    Column("event_type", String),
    awsathena_file_format="PARQUET",
)

with engine.connect() as conn:
    for database in ("north", "south"):
        conn.execution_options(schema_translate_map={None: database})
        events.create(conn, checkfirst=True)
        options = inspect(conn).get_table_options("events", schema=database)
        print(f"{database}.events", options["awsathena_location"])
```

The `None` key maps a table with no declared schema to the current shop’s database.
On the first run, `events.create()` registers each missing table.
On subsequent runs, `checkfirst=True` skips tables that already exist.
The final two lines read the location from the catalog, so they also reveal an existing table that points somewhere else. [SQLAlchemy schema translation][translation]

Compare the reported locations with the prefixes where the shops deliver their files.

| Athena table | Expected S3 data prefix |
| --- | --- |
| `north.events` | `s3://example-bucket/warehouse/north/events/` |
| `south.events` | `s3://example-bucket/warehouse/south/events/` |

With PyAthena 4.3.0 and the same SQLAlchemy version, the job checked for `north.events`.
When the table was missing, SQLAlchemy raised `StatementError` while rendering the schema map, before PyAthena could send `CREATE TABLE` to Athena.

## Choosing the S3 location

The connection’s `location` is the root for table data.
PyAthena appends the mapped database and table name, which matches the shops’ export layout.
If you omit the connection’s `location` and the table has no explicit location, PyAthena uses the S3 staging directory as the root. [Table options][table-options]

If the shops export to a different layout, such as `incoming/north/` and `incoming/south/`, construct a `Table` with its own `MetaData()` for each shop and set its full S3 prefix with `awsathena_location`.
A fixed `awsathena_location` on the shared `events` definition would point both shops’ tables at the same files. [Table options][table-options]

On SQLAlchemy 2.0.48 and later, PyAthena 4.4.0 picks up DDL settings passed through `create_engine(..., connect_args=...)` when the engine opens its first connection.
Use the URL for settings that must apply before the first connection opens or when a custom `creator` or pool supplies the connection. [4.4.0 SQLAlchemy connection changes][ddl-settings]

## Looking up an existing table

SQLAlchemy’s inspector takes a database name directly, so the example passes `schema=database` to `get_table_options()`.
Omitting `schema` would look up `default.events` on this connection.
In 4.4.0, `inspect(conn).default_schema_name` reports the database configured for the default cursor on the engine’s first connection, here `default`. [Reflection and identifiers][reflection]

## S3 filesystem changes

If you call PyAthena’s S3 filesystem directly, import the connection helper with `from pyathena.fs import s3_filesystem`.
PyAthena 4.4.0 emits a `DeprecationWarning` when you call `pyathena.filesystem.s3_filesystem()`, and 5.0.0 removes that helper. [4.4.0 release notes][release] [5.0.0 release notes][release-500]
`fs.cat_file()` also accepts an `S3Path` from `pyathena.filesystem.s3_path`, so you can read a key such as `events/x?versionId=v1` literally. [Filesystem path addressing][paths]

## Plans for the 4.x series

I expect 4.4.0 to be the last minor release in the 4.x series, with any further 4.x releases limited to patches.
The 4.4.1 backports target fixes such as quoting view names in SQLAlchemy’s `CREATE VIEW` and `DROP VIEW`. [4.4.1 backports][patch-441]
The scope and timing of a possible 4.4.2 release are still open. [4.4.2 milestone][patch-442]

I’m also considering publishing PyAthena’s S3 filesystem as a separate package so that applications could use it without installing the Athena client.
If I do, I’ll most likely call it `s3filesystem`. [Package proposal][package-name] [Standalone filesystem review][standalone]

## Athena’s DuckDB engine in 5.0.0

I released PyAthena 5.0.0 on December 4, 2026 (UTC). [5.0.0 release notes][release-500]
Its main feature is support for Amazon Athena’s new DuckDB engine, which AWS has made available in public preview. [AWS announcement][duckdb-preview] [Athena preview guide][duckdb-guide]

In 5.0.0, the `awsathena+rest` dialect looks up the workgroup’s engine by default.
To select DuckDB explicitly, set `engine_version=DuckDB` in the connection URL.
On Athena engine version 3, the example above generates `STORED AS PARQUET`.
On a DuckDB connection, `Table.create()` generates `format = 'PARQUET'` in the `WITH` clause of `CREATE TABLE`. [PyAthena’s DuckDB support][duckdb-support]

[release]: https://github.com/pyathena-dev/PyAthena/releases/tag/v4.4.0
[release-500]: https://github.com/pyathena-dev/PyAthena/releases/tag/v5.0.0
[athena-locations]: https://docs.aws.amazon.com/athena/latest/ug/tables-location-format.html
[translation]: https://docs.sqlalchemy.org/en/20/core/connections.html#translation-of-schema-names
[table-options]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/sqlalchemy.md#table-options
[ddl-settings]: https://github.com/pyathena-dev/PyAthena/pull/1594
[reflection]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/sqlalchemy.md#reflection-and-identifiers
[paths]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/filesystem.md#keys-that-look-like-version-paths
[patch-441]: https://github.com/pyathena-dev/PyAthena/issues/1649
[patch-442]: https://github.com/pyathena-dev/PyAthena/milestone/8
[package-name]: https://github.com/pyathena-dev/PyAthena/issues/1315#issuecomment-6950805821
[standalone]: https://github.com/pyathena-dev/PyAthena/issues/1326
[duckdb-preview]: https://aws.amazon.com/about-aws/whats-new/2026/12/amazon-athena-now-powered-by-duckdb/
[duckdb-guide]: https://docs.aws.amazon.com/athena/latest/ug/duckdb-workgroups.html
[duckdb-support]: https://github.com/pyathena-dev/PyAthena/blob/v5.0.0/docs/sqlalchemy.md#athena-duckdb
