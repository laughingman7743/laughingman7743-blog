+++
title = "Creating Athena tables with SQLAlchemy in PyAthena 4.4.0"
description = "Compare the Athena table name and S3 location that PyAthena 4.3.0 and 4.4.0 generate from the same SQLAlchemy schema map, and see how to inspect the table."
date = 2026-12-01T23:41:37+09:00
draft = false

[taxonomies]
tags = ["AWS", "Athena", "Python", "SQLAlchemy"]
+++

I released **PyAthena 4.4.0** on December 1 (Japan time).
When an application maps a named SQLAlchemy schema to an Athena database, `CREATE TABLE` now uses that database for both the external table name and the schema directory in its default S3 location.
In 4.3.0, PyAthena took both names from the schema in the Python table definition. [Release notes][release]

## Previewing the table definition

Suppose an application defines `logical.events` once and maps `logical` to `analytics` for one deployment.
The connection opens in a database called `shared`.
We can see where the table would be created by compiling its data definition language (DDL) statement locally with placeholder credentials and bucket names.

Both the `sqlalchemy` and `aiosqlalchemy` extras now require SQLAlchemy 2.0.44 or later.
This command installs the versions I used for the example.

```sh
python -m pip install "PyAthena[sqlalchemy]==4.4.0" "SQLAlchemy==2.0.58"
```

```python
from sqlalchemy import URL, Column, Integer, MetaData, Table, create_engine, inspect
from sqlalchemy.schema import CreateTable

url = URL.create(
    "awsathena+rest",
    username="example",
    password="example",
    host="athena.us-west-2.amazonaws.com",
    database="shared",
    query={
        "location": "s3://example-bucket/warehouse/",
        "s3_staging_dir": "s3://example-bucket/query-results/",
    },
)
engine = create_engine(url)
events = Table("events", MetaData(schema="logical"), Column("id", Integer))
schema_map = {"logical": "analytics"}

with engine.connect() as conn:
    ddl = CreateTable(events).compile(
        bind=conn, schema_translate_map=schema_map, render_schema_translate=True
    )
    print(ddl)
    print(inspect(conn).default_schema_name)

engine.dispose()
```

The example passes the map to `compile()` to print the translated names.
To apply the same map when creating tables, set `conn.execution_options(schema_translate_map=schema_map)` on the connection used to issue the DDL. [SQLAlchemy schema translation][translation]

Holding SQLAlchemy at 2.0.58 and upgrading PyAthena from 4.3.0 to 4.4.0 changed two lines of the printed SQL.

```diff
-CREATE EXTERNAL TABLE logical.events (
+CREATE EXTERNAL TABLE analytics.events (
     id INT
 )
-LOCATION 's3://example-bucket/warehouse/logical/events/'
+LOCATION 's3://example-bucket/warehouse/analytics/events/'
```

If the application ran the 4.3.0 DDL, check the catalog entry and data prefix for `logical.events` before creating `analytics.events`.

## Choosing the S3 location

The example sets the connection's `location` to `s3://example-bucket/warehouse/`, so PyAthena appends the mapped database and table name to that prefix.
To use an existing dataset at a specific prefix, supply its full S3 location as `awsathena_location` on the `Table` itself.
When both location options are omitted, PyAthena uses the S3 staging directory as the base.
A `s3_staging_dir` entry in `cursor_kwargs` overrides the connection setting, even when the entry is `None`.
Without that entry, the dialect uses the connection's `s3_staging_dir` and falls back to `AWS_ATHENA_S3_STAGING_DIR` when the connection value is `None`.
If this leaves an ordinary external table without a location, compiling its `CREATE TABLE` raises `CompileError`. [Table options][table-options]

On SQLAlchemy 2.0.48 and later, the timing matters if the application passes DDL settings such as `location` through `create_engine(..., connect_args=...)`.
In 4.4.0 the dialect records those settings when it opens the engine's first connection and uses them for subsequent DDL.
A statement compiled before that connection opens uses the URL settings.
If a custom `creator` or a supplied pool provides the underlying connection, put the DDL settings in the URL. [Table options][table-options]

## Inspecting the table

The example's final `print()` shows `shared` in 4.4.0 and `None` in 4.3.0.
In 4.4.0 the engine takes `Inspector.default_schema_name` from the cursor database of its first connection.
Here that database comes from the URL.
Setting `cursor_kwargs["schema_name"]` overrides it, and an empty or unset cursor database resolves to Athena's `default`. [Reflection and identifiers][reflection]

The inspector takes a database name directly.
Once the table exists, `inspect(conn).get_columns("events", schema="analytics")` reads its columns.
On the same connection, `get_columns("events")` looks for the table in `shared`. [SQLAlchemy schema translation][translation]

## S3 filesystem changes

Code that obtains an S3 filesystem from a PyAthena connection can now use `from pyathena.fs import s3_filesystem`.
Calling the old `pyathena.filesystem.s3_filesystem()` emits a `DeprecationWarning`.
For a key whose name ends in a version query, `fs.cat_file()` now accepts an `S3Path` from `pyathena.filesystem.s3_path`.
For example, `S3Path("example-bucket", "events/x?versionId=v1")` names the entire key, and the string `s3://example-bucket/events/x?versionId=v1` selects version `v1` of `events/x`. [Filesystem path addressing][paths]

## Plans for the 4.x series

I expect 4.4.0 to be the last minor release in the 4.x series, with any further 4.x releases limited to patches.
The 4.4.1 backports target fixes such as quoting view names in SQLAlchemy's `CREATE VIEW` and `DROP VIEW`. [4.4.1 backports][patch-441]
The 4.4.2 milestone tracks deferred S3 fixes, including one for stale entries in the listing cache. [4.4.2 milestone][patch-442]
The 5.0.0 milestone tracks work on SQLAlchemy array comparisons and on how filesystem methods parse S3 paths. [5.0.0 milestone][next-major]

I'm also considering publishing PyAthena's S3 filesystem as a separate package so that applications could use it without installing the Athena client.
If I do, I'll most likely call it `s3filesystem`. [Package proposal][package-name] [Standalone filesystem review][standalone]

[release]: https://github.com/pyathena-dev/PyAthena/releases/tag/v4.4.0
[translation]: https://docs.sqlalchemy.org/en/20/core/connections.html#translation-of-schema-names
[table-options]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/sqlalchemy.md#table-options
[reflection]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/sqlalchemy.md#reflection-and-identifiers
[paths]: https://github.com/pyathena-dev/PyAthena/blob/v4.4.0/docs/filesystem.md#keys-that-look-like-version-paths
[patch-441]: https://github.com/pyathena-dev/PyAthena/issues/1649
[patch-442]: https://github.com/pyathena-dev/PyAthena/milestone/8
[next-major]: https://github.com/pyathena-dev/PyAthena/milestone/2
[package-name]: https://github.com/pyathena-dev/PyAthena/issues/1315#issuecomment-6950805821
[standalone]: https://github.com/pyathena-dev/PyAthena/issues/1326
