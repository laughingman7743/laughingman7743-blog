+++
title = "Releasing flink-connector-gcp 1.7.0 with Debezium-compatible change streams for Spanner and Bigtable"
description = "Publish Spanner and Bigtable changes to Kafka from Flink SQL. See how the Spanner capture type affects an order update and what to check before upgrading from 1.6.0."
date = 2026-12-27T21:10:00+09:00
authors = ["laughingman7743"]
draft = false

[taxonomies]
tags = ["Flink", "GCP", "Spanner", "Bigtable", "Debezium", "Kafka", "BigQuery", "Firestore", "PubSub"]
+++

I have released **flink-connector-gcp 1.7.0**.
The Spanner and Bigtable sources can now build Debezium-compatible change data capture (CDC) records for Kafka in Flink SQL and the DataStream API.

In earlier releases, a Flink SQL job could use Flink's `debezium-json` writer to publish Spanner changes.
Given the old and new rows of an update, the writer sends a delete followed by a create.
Neither message includes the `source` fields that tell a consumer when the change committed.
With 1.7.0, the Spanner source can put both rows and the commit timestamp in a single record for Kafka.

This release also adds support for Flink 2.4 and Bigtable continuous materialized views, and extends OpenTelemetry tracing to more connectors.
Before upgrading, check the [supported Flink versions](#supported-flink-versions) and make sure each BigQuery query source specifies a location.

[Release notes and SQL connector downloads][release] · [Version 1.7.0 documentation][docs] · [Previous release article][previous]

## Sending an order update to Kafka

In [my earlier Spanner example][spanner-post], one Flink job wrote changes directly to BigQuery.
Suppose two applications now need those changes.
One keeps a copy of each order and the other counts orders by status.
A Kafka topic lets each application read the changes at its own pace.

For order 42, the status changes from `paid` to `shipped`.
With a Spanner change stream that captures `NEW_ROW_AND_OLD_VALUES`, the Kafka message key is `{"order_id":42}` and the value looks like this.

```json
{
  "before": {"order_id": 42, "status": "paid", "currency": "USD"},
  "after": {"order_id": 42, "status": "shipped", "currency": "USD"},
  "op": "u",
  "source": {
    "connector": "spanner",
    "ts_ns": 1798329600123456000,
    "server_transaction_id": "tx",
    "sequence": "000012",
    "mod_number": 0
  },
  "ts_ms": 1798329600456
}
```

The first application can replace its copy of order 42 with `after`.
The second can subtract one from the count for `paid` and add one to the count for `shipped`.
It needs the old status in `before` to know which count to decrease.

The Spanner source builds this **Debezium envelope** and emits it as one insert into the Flink table, even for an update (`u`) or a delete (`d`).
That is why the Kafka sink below uses ordinary `json`.
A second Flink job can read the topic with `debezium-json`, which turns this update into an `UPDATE_BEFORE` row followed by an `UPDATE_AFTER` row. [Spanner Debezium envelopes][spanner-sql]

## Publishing Spanner changes with Flink SQL

Start with an existing `orders` table in a Spanner database that uses the [GoogleSQL dialect][spanner-dialect].
The table has an `INT64` primary key named `order_id` and two `STRING` columns, `status` and `currency`.

In Spanner, [create a change stream][watch] named `sales_changes` for the whole table (`FOR orders`) with the value capture type `NEW_ROW_AND_OLD_VALUES`.
Spanner tracks the primary key automatically.
Give the job permission to read the stream and database metadata, and to write to a new Kafka topic, `orders-v2`. [Spanner source permissions][spanner-stream]

This example uses Flink 2.3.1.
Install both SQL connector JARs in the `lib/` directories of the SQL client and the cluster.

- [`flink-sql-connector-gcp-spanner-1.7.0.jar`][release]
- [`flink-sql-connector-kafka-5.1.0-2.3.jar`][kafka-sql]

Enable periodic checkpoints and replace the resource names and broker address before running the following statements in the Flink SQL client.
The two `CREATE TABLE` statements register the Spanner source and the Kafka sink in Flink.

```sql
CREATE TABLE order_envelopes (
  key_order_id BIGINT,
  `before` ROW<order_id BIGINT, status STRING, currency STRING>,
  `after` ROW<order_id BIGINT, status STRING, currency STRING>,
  op STRING,
  `source` ROW<connector STRING, ts_ns BIGINT, server_transaction_id STRING,
               `sequence` STRING, mod_number INT>,
  ts_ms BIGINT
) WITH (
  'connector' = 'spanner',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'database' = 'orders-db',
  'table' = 'orders',
  'scan.mode' = 'change-stream',
  'scan.change-stream.name' = 'sales_changes',
  'scan.change-stream.changelog-mode' = 'debezium'
);

CREATE TABLE order_topic (
  key_order_id BIGINT,
  `before` ROW<order_id BIGINT, status STRING, currency STRING>,
  `after` ROW<order_id BIGINT, status STRING, currency STRING>,
  op STRING,
  `source` ROW<connector STRING, ts_ns BIGINT, server_transaction_id STRING,
               `sequence` STRING, mod_number INT>,
  ts_ms BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders-v2',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'key.fields' = 'key_order_id',
  'key.fields-prefix' = 'key_',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

INSERT INTO order_topic SELECT * FROM order_envelopes;
```

The Spanner SQL source can copy the entire primary key to the top level, one column per key field.
In 1.7.0, the prefix for these columns is fixed at `key_`, so the source copies `order_id` into `key_order_id`.
With `key.fields-prefix` set to `key_`, the Kafka sink strips the prefix and writes `{"order_id":42}` as the key.
`EXCEPT_KEY` leaves `key_order_id` out of the value, while `order_id` stays in both images of the update.

After a failure, consumers can [deduplicate whole updates][spanner-stream] using the order ID and the transaction ID, sequence and modification number in `source`.
The outer `ts_ms` records processing time and can change on replay.

`source.ts_ns` expresses Spanner's [microsecond commit timestamps][commit-time] in nanoseconds.
It orders separate transactions that update the status of order 42.
If one transaction changes only `status` and another only `currency`, they can share a timestamp.
`source.sequence` orders records within a transaction, so it cannot break that tie.

A replica that accepts only newer timestamps could drop one of those updates.
If the replica needs a [strict order][spanner-order] for those updates, writers can increment a shared version column on that order in every transaction that changes either field.
Both transactions then write the same field, so Spanner assigns them distinct commit timestamps.

A fresh job starts at `latest` by default and emits no initial snapshot.
To try the example, start the job before changing the order.
A consumer maintaining counts for an existing table needs an initial count and a way to apply subsequent changes without gaps or double counting.

For DataStream jobs, `DebeziumEnvelopeFunction` converts changes for one Spanner table.
A job can read one change stream and apply a separate function for each table it needs.
The [DataStream example][spanner-java] shows how to serialize the Kafka key and includes [JSON and Avro serializers][spanner-formats].
The job also needs [`flink-table-runtime` on the classpath][spanner-runtime].

## Choosing a Spanner value capture type

For the two applications sharing this topic, I would use `NEW_ROW_AND_OLD_VALUES`.
The replica gets the whole new order, and the counter gets the old status.
If you only need the replica, `NEW_ROW` is enough.

Suppose the warehouse ships order 42 and changes only its status.
With either of the other two capture types, replacing the replica's row with `after` would overwrite `USD` with `NULL`.
The same SQL accepts all four types, and both images always carry the order ID for this update.

<div style="overflow-x: auto;" tabindex="0" role="region" aria-label="Order status and currency by Spanner capture type">

| Capture type | Old status | Old currency | New status | New currency |
| --- | --- | --- | --- | --- |
| `NEW_ROW_AND_OLD_VALUES` | `paid` | `USD` | `shipped` | `USD` |
| `NEW_ROW` | `null` | `null` | `shipped` | `USD` |
| `OLD_AND_NEW_VALUES` | `paid` | `null` | `shipped` | `null` |
| `NEW_VALUES` | `null` | `null` | `shipped` | `null` |

</div>

With `NEW_VALUES` and `OLD_AND_NEW_VALUES`, Spanner sends only the key and changed columns for an update.
The connector fills in `null` for the missing currency.
From `after.currency` alone, the replica cannot tell whether the order kept its currency or someone explicitly cleared it.
With `OLD_AND_NEW_VALUES`, clearing the currency would put `USD` in `before.currency`, while changing only the status leaves both currency fields null.
Keep non-key fields nullable in both the source and the consumer schemas. [Images by capture type][images]

With `NEW_ROW_AND_OLD_VALUES`, Spanner sends the complete new row and the old values of changed columns.
The connector copies the new row and puts those old values back to reconstruct the complete `before` image.
That also lets the second application count orders by currency and status together.

Changing the capture type on a running stream changes the images as soon as the source sees a record with the new type.
The job keeps running, so check every consumer before making that change. [Example records from Spanner][capture-evidence]

## Moving from Debezium's Spanner connector

Use a new topic when moving from Debezium's Spanner connector, and new Schema Registry subjects if using Avro.
The connectors differ in how they represent timestamps and decimals and which fields they put in `source`.
Even with `NEW_ROW_AND_OLD_VALUES`, Debezium's Spanner connector leaves unchanged non-key fields such as the old currency null in the decoded update.

Use JSON if the Spanner row includes a `TIMESTAMP`.
Flink's `avro-confluent` writer [cannot encode the `TIMESTAMP_LTZ` type][compatibility] that the connector produces for that column.

Flink's `debezium-avro-confluent` reader skips the message's `source` field.
If you need the commit time or transaction ID, [read the full Avro record as a `GenericRecord`][spanner-avro-reader].

A delete carries `op = d`, a `before` image and a null `after`.
The Flink Spanner connector sends no Kafka tombstone after it, so a compacted topic can retain the delete record for that key.

## Publishing Bigtable changes

Bigtable change streams describe mutations to cells.
Writing one cell can tell us that order 42 shipped, but it tells us nothing about the old status.
What goes into Kafka depends on how the application stores the order.

Install [`flink-sql-connector-gcp-bigtable`][release] on the SQL client and cluster for both Bigtable examples.
The [change stream DDL][bigtable-sql] sets `scan.mode` to `change-stream`, supplies `scan.app-profile-id` and sets `scan.change-stream.changelog-mode` to `debezium`.
Choose [one of two inputs][bigtable-inputs] with `scan.change-stream.debezium.input-mode`.

Choose **`selected-cell`** for a replica when one cell holds the order's entire value and the row key holds its ID.
Write that cell through the cluster named by `scan.change-stream.selected-cell.source-cluster-id`, replacing it in a single atomic mutation that deletes all versions of the column or its family and then sets the cell exactly once. [Writer requirements][selected]

Suppose the cell now holds `{"status":"shipped","currency":"USD"}`.
Decode the eight-byte, big-endian row key as a `BIGINT` and use `'decode.trailing-bytes' = 'reject'` to catch longer keys.
For `selected-cell`, the Bigtable SQL source requires exactly one top-level copy of the row key.
Like Spanner, it requires the `key_` prefix in 1.7.0, so declare `key_order_id BIGINT` for the `order_id` field.
Use a separate topic such as `bt-orders` with the Kafka key and JSON format settings from the Spanner example.
The key is `{"order_id":42}` and the value can look like this.

```json
{
  "before": {"order_id": 42, "status": null, "currency": null},
  "after": {"order_id": 42, "status": "shipped", "currency": "USD"},
  "op": "u",
  "source": {"connector": "bigtable", "ts_ns": 1798329600123456000, "tie_breaker": 1}
}
```

The replica can use `after` to replace order 42.
To keep a replay of `paid` from overwriting `shipped`, compare `source.ts_ns` and then `source.tie_breaker` for each order.

Only the key has a value in `before`, so the counter would have to remember each order's previous status to know which count to decrease.
A full delete without a replacement produces `d`, and the source ignores garbage collection by default.

Choose **`envelope`** for a history of every mutation, including garbage collection.
Each record carries `op = c` and the row key and mutation entries in `after`.
The SQL source rejects a `key_` copy for this input.
Use an uncompacted topic without a message key.
Compacting by row key could discard an earlier mutation that changed a different cell.

For a BigQuery CDC replica, the new [`bigtable` profile][bigtable-order] uses the three `source` fields above to order changes by commit time and tie breaker.
BigQuery also added CDC support for [Iceberg managed tables][iceberg] in Preview, with no connector change.
These tables discard a delete that arrives before its row.

## Reading a Bigtable materialized view

A continuous materialized view can group orders by customer ID so that Flink can look up a customer's order count in one read.
In this example, the query for the existing `order-totals` view returns the UTF-8 bytes of the customer ID as `_key` and the count as `order_count`.
Flink reads that key as a `STRING` and the count from the `default` column family.
Declare the view's output columns and use `materialized-view-id` in place of `table`.

```sql
CREATE TABLE order_totals (
  customer_id STRING,
  `default` ROW<order_count BIGINT>,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
  'connector' = 'bigtable',
  'project' = 'my-project',
  'instance' = 'my-instance',
  'materialized-view-id' = 'order-totals'
);
```

Scans and lookups, including a `FULL` cache load, read the view.
The view can lag behind the table and cannot serve as a change stream. [Materialized views][views]

## OpenTelemetry tracing in more connectors

Version 1.7.0 adds tracing for Spanner, Cloud Tasks, Firestore in both modes and BigQuery REST calls from the sink and query source.
Tracing is off by default.
BigQuery Storage Read and Write API calls and Bigtable operations remain outside this coverage.

To enable tracing, replace the bundled SQL JAR with the plain connector and its dependencies on the client and cluster.
The bundled SQL JARs reject the tracing options during planning.
For the Spanner example, use `flink-connector-gcp-spanner`, attach the OpenTelemetry Java agent to the TaskManagers and set `'opentelemetry-tracing.enabled' = 'true'` on `order_envelopes`.
The trace covers the client's partition reads on the TaskManagers and omits coordination on the JobManager. [Tracing guide][tracing]

With BigQuery tracing on, losing the response to a job submission can cause query planning, a `FILE_LOADS` commit or a stop with savepoint to fail when the client tries to reattach to the job.
Leave tracing off for those operations to avoid this [recovery problem][load-tracing].

## Fixes for BigQuery, Firestore and Pub/Sub

- **BigQuery file loads.** In every BigQuery SQL JAR from 1.0.0 through 1.6.0, `FILE_LOADS` failed with `UnsatisfiedLinkError` on the first staged Avro block when using the default Zstandard compression.
  [My Flink SQL example on Kubernetes][loads-post] uses the 1.7.0 BigQuery SQL JAR to avoid this failure.
  The plain `flink-connector-gcp-bigquery` artifact was unaffected.
  The sink also retries transient errors when opening a Cloud Storage upload and when deleting staged files.
  Deletion now takes up to six attempts by default, which can lengthen a commit during an outage. [File loads][loads]
- **Firestore write stalls.** In 1.2.0 through 1.6.0, the rate limiter in a Native-mode sink with no ceiling could overflow after a writer had run for about 190 minutes.
  The writer then paused for up to a second about every two seconds.
  With throttling disabled, the pauses could start with the first writes.
  No writes were lost. [Firestore throttling][firestore]
- **Pub/Sub message loss.** With the `DROP` deserialization policy, Flink's JSON format could wrap a Java `Error` thrown by a downstream operator chained to the source.
  The source could then acknowledge a valid message as unreadable while the job kept running.
  The original error now fails the job and the message goes back to Pub/Sub. [Fix details][pubsub-fix]

## Upgrading from 1.6.0

### Supported Flink versions

The project supports the two most recent Flink 2.x minor releases.
For Flink 2.3 and 2.4, use the `io.github.flink-gcp` artifacts at `1.7.0`.
For Flink 1.20 LTS, use `1.7.0-1.20`.

Version `1.7.0` may still work on Flink 2.2, which is outside the supported range for this release.
For official support on Flink 2.2, use `1.6.0` until you upgrade Flink.

### Required changes before upgrading

1. **Set the BigQuery query location.** A source using `scan.query` or `scan.materialize-views` now requires `scan.query-location` even in `US` and `EU`.
   For a dataset in `us-central1`, set `'scan.query-location' = 'us-central1'` or call `queryLocation("us-central1")` with `query(...)` or `materializeViews()`.
   BigQuery needs the location to find a regional job if the submission response is lost.
   The [query tracing limitation][query-tracing] still applies.
   The BigQuery catalog supplies the location for a view and now needs `bigquery.datasets.get` on its dataset. [Query sources][queries] · [Catalog views][catalog]
2. **Update exhaustive Java `switch` expressions.** Both Spanner and Bigtable add `DEBEZIUM` to `ChangeStreamChangelogMode`.
   Code that lists the previous constants without a `default` needs the new case to compile.

### Behavior changes to check

- **Firestore write rates.** Each Native-mode writer subtask now ramps up to 10,000 operations per second by default, or to the configured starting rate if it is higher.
  With throttling disabled the ceiling is 20,000 per writer.
  To set a different ceiling, enable throttling and set `sink.throttling.max-ops-per-second` to a finite rate.
  A long idle period can still stall the writer. [Firestore throttling][firestore]
- **Firestore traces.** With a Java agent or global SDK, Native-mode jobs using the plain connector could already record client spans on 1.6.0.
  To keep the TaskManager spans, call `enableOpenTelemetryTracing()` or set `'opentelemetry-tracing.enabled' = 'true'`.
  The connector no longer records the JobManager's planning spans. [Firestore tracing][firestore-tracing]
- **Bigtable garbage collection.** In 1.6.0, garbage collection of the selected cell failed a `selected-cell` job.
  In 1.7.0 both the existing mode and the Debezium `selected-cell` input ignore it by default, leaving the row downstream.
  Setting `scan.change-stream.selected-cell.garbage-collection` to `delete` can remove that row even if Bigtable collected only an older version. [Garbage collection][gc]
- **Bounded sources.** BigQuery, Bigtable scans, Spanner batch reads and Firestore in both modes now plan when the first reader requests a split.
  The first record can arrive later, and planning errors such as a missing permission surface only once a reader runs.

### Restarting the job

Stop each job with a savepoint, install matching connector versions on the client and cluster, restart the processes that load those JARs and resubmit from the savepoint.
This builds a new job graph while keeping the existing state.
The connector checkpoint formats are unchanged from 1.6.0. [Upgrade guide][upgrade]

The [full release notes][release] cover the remaining changes and known issues, including recovery from unaligned checkpoints.

[release]: https://github.com/flink-gcp/flink-connector-gcp/releases/tag/v1.7.0
[docs]: https://flink-gcp.github.io/flink-connector-gcp/1.7/
[previous]: https://blog.laughingman7743.org/posts/flink-connector-gcp-1-6-0/
[spanner-post]: https://blog.laughingman7743.org/posts/flink-connector-gcp-spanner/
[spanner-sql]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/spanner/#debezium-envelopes
[spanner-dialect]: https://docs.cloud.google.com/spanner/docs/choose-googlesql-or-postgres
[watch]: https://docs.cloud.google.com/spanner/docs/change-streams/manage
[spanner-stream]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/spanner/#checkpoints-and-delivery
[kafka-sql]: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/table/kafka/#dependencies
[commit-time]: https://docs.cloud.google.com/spanner/docs/commit-timestamp
[spanner-order]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigquery/#spanner-commit-timestamps-record-sequences-and-mod-numbers
[images]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/spanner/#images-by-capture-type
[capture-evidence]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/docs/adr/0221-spanner-change-streams-emit-one-debezium-envelope-per-mod.md#evidence
[compatibility]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/spanner/#consumer-compatibility
[spanner-java]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/flink-connector-gcp-docs-validation/src/test/java/io/github/flink/gcp/connector/docs/SpannerDebeziumKafka.java
[spanner-runtime]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/spanner/#debezium-envelopes
[spanner-formats]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/flink-connector-gcp-docs-validation/src/test/java/io/github/flink/gcp/connector/docs/SpannerDebeziumKafka.java#L97-L132
[spanner-avro-reader]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/flink-connector-gcp-docs-validation/src/test/java/io/github/flink/gcp/connector/docs/BigQueryExamplesDebeziumSpannerCdc.java#L60-L70
[bigtable-sql]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/flink-connector-gcp-docs-validation/src/test/resources/sql-snippets/BigtableTableReference.sql#L273-L386
[bigtable-inputs]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigtable/#debezium-records
[selected]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigtable/#selected-cell-upserts
[gc]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigtable/#garbage-collection-of-the-selected-cell
[bigtable-order]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigquery/#bigtable-commit-timestamps-and-tie-breakers
[iceberg]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/bigquery/#iceberg-managed-tables
[views]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigtable/#materialized-views
[tracing]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/tracing/
[load-tracing]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/bigquery/#a-file_loads-recovery-the-tracing-breaks
[loads-post]: https://blog.laughingman7743.org/posts/flink-bigquery-file-loads-kubernetes/
[loads]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/bigquery/#file-loads
[pubsub-fix]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.7.0/docs/adr/0108-a-source-deserializer-collector-forwards-records-directly-on-the-task-thread.md#evidence
[queries]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/bigquery/#reading-a-query-or-a-view
[query-tracing]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/bigquery/#a-query-job-submission-the-tracing-breaks
[catalog]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/table/bigquery/#views
[firestore]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/firestore/#throttling
[firestore-tracing]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/datastream/firestore/#opentelemetry-tracing
[upgrade]: https://flink-gcp.github.io/flink-connector-gcp/1.7/docs/connectors/#upgrading-the-connector
