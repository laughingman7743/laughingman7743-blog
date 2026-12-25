+++
title = "Releasing flink-connector-gcp 1.5.0 with full-cache joins and new change stream defaults"
description = "Spanner and Bigtable now wait for a checkpoint at partition handoff. BigQuery, Firestore and Datastore gain full-cache joins, and Pub/Sub SQL gains per-split watermarks."
date = 2026-11-29T14:45:05+09:00
updated = 2026-12-07T08:49:22+09:00
draft = false

[taxonomies]
tags = ["Flink", "GCP", "Spanner", "Bigtable", "BigQuery", "Firestore", "Datastore", "PubSub"]
+++

I have released **flink-connector-gcp 1.5.0**.
If a job reads Spanner or Bigtable change streams, a partition split or merge can now add a checkpoint's wait after upgrading from 1.4.0.
Flink SQL jobs can now join a stream to a cached BigQuery, Firestore or Datastore table and generate Pub/Sub watermarks per split.

[Release notes and SQL connector downloads][release] · [Version 1.5 documentation][docs] · [Previous release article][previous]

Links below to individual documentation pages open the latest release, which may describe later changes.

## Partition handoff in Spanner and Bigtable change streams

The Spanner and Bigtable connectors support change data capture (CDC) by reading change streams.
In 1.5.0 both sources normally wait for a Flink checkpoint to complete before reading a successor partition after a split or merge.

An analyst checking a flash sale sees nine mugs available in the data warehouse.
The sale opened with ten, and two customers checked out seconds apart, each reserving one mug.
That leaves eight.

Reservations are the only changes to available stock in this sale.
Each checkout inserts an order line into `sale_allocations` and reduces `sale_stock.available_qty` for the same sale and SKU in one Spanner transaction.
Flink streams both tables to the warehouse, where the sink in this example overwrites the stock row with each arriving update.

```sql
SELECT s.sale_id, s.sku,
       s.opening_qty - COALESCE(SUM(a.qty), 0) AS expected_qty,
       s.available_qty AS reported_qty
FROM sale_stock AS s
LEFT JOIN sale_allocations AS a
  ON a.sale_id = s.sale_id AND a.sku = s.sku
GROUP BY s.sale_id, s.sku, s.opening_qty, s.available_qty
HAVING s.opening_qty - COALESCE(SUM(a.qty), 0) <> s.available_qty;
```

Suppose the change-stream partition carrying the mug's stock row splits between the commits for orders A and B.
When Flink is catching up on a backlog, it can read both committed changes back to back.
With the 1.4.0 source, A's stock update from the parent partition could still be in a network buffer when a second Flink reader sent B's update from the child.

| Available mugs | First stock update | Second stock update |
| --- | --- | --- |
| Committed in Spanner | 9 (order A) | 8 (order B) |
| Applied in the warehouse | 8 (order B) | 9 (order A) |

The two order lines add up to two mugs in either arrival order.
The stock row keeps A's older value, so even after all four changes have arrived, the query returns `expected_qty = 8` and `reported_qty = 9`.

A Spanner-to-BigQuery job that enables the BigQuery CDC sink must supply ordering metadata, which the sink writes as `_CHANGE_SEQUENCE_NUMBER`.
If B's later update carries the higher sequence number, BigQuery keeps eight after applying both changes and the query returns no row for the mug. [BigQuery CDC ordering][bq-cdc]

With the default `'scan.change-stream.partition-handoff' = 'after-checkpoint'`, a waiting successor can start once a checkpoint taken after its parents finish has completed.
At an aligned checkpoint, a downstream operator that finishes its input before the barrier has already processed order A's stock update when the child starts.
This protects the order between failures.
An unaligned checkpoint can capture records still in flight across a shuffle, an asynchronous operator can checkpoint work it will finish later, and recovery can replay an earlier update.
At source parallelism one, a successor needs no handoff checkpoint because the records take one path.
A parent whose reader emitted no records adds no wait of its own. [Spanner handoff][spanner-handoff] · [Bigtable handoff][bigtable-handoff]

For a successor that waits, budget up to one checkpoint interval plus the time the checkpoint takes to complete under normal progress.
Failed checkpoints or backpressure on the reader can extend the wait.
Spanner's source watermark also follows positions recorded in completed checkpoints.
Windows driven by that watermark, including Flink SQL windows using `SOURCE_WATERMARK()`, typically fire about one checkpoint interval plus the checkpoint duration later than in 1.4.0.
In Bigtable, an application watermark with a shorter out-of-orderness allowance than the handoff delay can make a successor's first records late.
If the downstream operators and sink can handle changes out of commit order, the source can use `'scan.change-stream.partition-handoff' = 'immediate'` to start children as soon as their parents finish.
Spanner's watermark still follows completed checkpoints with that setting. [Spanner event time][spanner-event-time]

Both sources set `scan.first-checkpoint-timeout` to ten minutes by default.
A held successor that has waited that long before any checkpoint completes can start, and the source uses immediate handoff until a checkpoint completes.
For a job with a long checkpoint interval, allow more than the interval plus the expected checkpoint duration so the first checkpoint has time to complete before the source switches to immediate handoff.
Spanner keeps its watermark at the start position until the first checkpoint completes or the timeout elapses from source startup.
If the timer expires first, the watermark follows the readers' current positions until a checkpoint completes.
Setting the timeout to zero waits indefinitely for a checkpoint, so a job that relies on the handoff should have checkpointing enabled. [Spanner handoff][spanner-handoff] · [Bigtable handoff][bigtable-handoff]

## Joining Pub/Sub orders to a BigQuery reference table

A **full lookup cache** suits a shipping-zone table that changes a few times a day when each participating TaskManager can hold two copies of the lookup data.
Flink loads the reference rows into TaskManager memory, indexes them by the join columns and answers lookups from that copy.
Version 1.5.0 adds this option to BigQuery, Firestore Native mode and Datastore mode.

This job reads JSON orders from an existing Pub/Sub subscription and looks up each order's region code in the BigQuery table `reference_data.shipping_zones`.
It appends the order and its shipping zone to `enriched_orders` in an existing BigQuery dataset named `analytics`.
Install both SQL connector JARs, `flink-sql-connector-gcp-pubsub` and `flink-sql-connector-gcp-bigquery`, for your Flink version. [SQL connector downloads][release]

```sql
SET 'execution.checkpointing.interval' = '1 min';

CREATE TABLE orders (
  order_id    STRING,
  region_code STRING,
  proc_time   AS PROCTIME()
) WITH (
  'connector' = 'pubsub',
  'project' = 'my-project',
  'subscription' = 'orders',
  'format' = 'json'
);

CREATE TABLE shipping_zones (
  region_code STRING,
  zone_name   STRING
) WITH (
  'connector' = 'bigquery',
  'project' = 'my-project',
  'dataset' = 'reference_data',
  'table' = 'shipping_zones',
  'lookup.cache' = 'FULL',
  'lookup.full-cache.reload-strategy' = 'PERIODIC',
  'lookup.full-cache.periodic-reload.interval' = '10 min'
);

CREATE TABLE enriched_orders (
  order_id    STRING,
  region_code STRING,
  zone_name   STRING
) WITH (
  'connector' = 'bigquery',
  'project' = 'my-project',
  'dataset' = 'analytics',
  'table' = 'enriched_orders'
);

INSERT INTO enriched_orders
SELECT o.order_id, o.region_code, z.zone_name
FROM orders AS o
LEFT JOIN shipping_zones FOR SYSTEM_TIME AS OF o.proc_time AS z
  ON o.region_code = z.region_code;
```

The join uses the cache available when Flink processes the order.
An order with no matching region code still reaches BigQuery with `NULL` in `zone_name`.
BigQuery offers lookup joins only with `FULL` because the Storage Read API has no point read.
Each participating TaskManager opens a read session on every load.
In this example, BigQuery meters the bytes scanned for both `region_code` and `zone_name`.
The planner rejects a lookup table configured with `scan.query`, `scan.materialize-views = true` or a fixed `scan.snapshot-time`.
The join column can be a top-level string such as `region_code` even if the table has no primary key.
If two rows carry the same code, an order joins to both. [BigQuery lookup reference][bq-lookup]

If a region changes shipping zones in BigQuery, new orders keep getting the cached zone until a reload picks up the change.
With the default `FIXED_DELAY` schedule, the configured interval is the wait between the end of one load and the start of the next.
The time it takes to load the reference table also affects how soon orders get the new zone.
Each participating TaskManager serves lookups from its old cache while it builds the replacement, so both copies must fit in memory at the same time.

If a reload fails, subsequent lookups fail and the job must restart to load the table again.
On Flink 1.20.5 and 2.2.1, the project observed that a probe could see an empty cache just before Flink recorded a failed initial load.
For the left join above, that order gets `NULL` for `zone_name` even if its zone exists in BigQuery.
The loading TaskManagers need permission to read the table and to create read sessions in the parent project (`scan.parent-project` when set). [BigQuery lookup reference][bq-lookup]

Firestore and Datastore charge for the documents or entities read on each load.
A Firestore collection-group table can join on document path, and Datastore can join on an unindexed property because the cache reads the entities and builds its own index. [Firestore full cache][firestore-cache] · [Datastore full cache][datastore-cache]

## When to enable per-split Pub/Sub watermarks

An hourly dashboard publishes one order count for east and west combined, using the time each order was published to Pub/Sub.
The dashboard has its own subscription for each region's orders so it does not share deliveries with another application.
One Flink subtask reads both subscriptions, `orders-east` and `orders-west`, with one split per subscription.
Just before 10:00, a delivery outage interrupts Flink's reads from the west.
Western orders still reach Pub/Sub and wait there while Flink keeps reading eastern orders.

When can Flink publish the count for 10:00–11:00?
It closes the hour when its watermark covers the last timestamp in that hour.
The SQL below sets the watermark five seconds behind the newest publish time it tracks.

- **Pushdown off (default).** Flink combines the rows first and uses the newest publish time from either subscription to advance one watermark.
  An eastern order alone can close the hour.
- **Pushdown on.** The Pub/Sub source tracks a watermark for each subscription.
  Flink uses the lower of the two, so both watermarks must cover the hour before it closes.

Flink has counted one eastern order published at 10:15.
It reads the next three messages in the order shown, with time for a watermark update between arrivals.

| Next message Flink reads (Pub/Sub publish time) | Pushdown off | Pushdown on |
| --- | --- | --- |
| East, 11:01 | Closes the hour with **1 order**. | Waits for the west. |
| West, 10:50 (after recovery) | The hour has closed. This order is left out. | Counts the western order and keeps the hour open. |
| West, 11:02 | The published count stays at **1**. | Closes the hour with **2 orders**. |

If the west delivers its 11:02 order first, its 10:50 order can still arrive after the hour closes, even with pushdown on.

Keep the default if the dashboard needs to publish during an outage and an undercount is acceptable.
Enable `scan.watermark-push-down.enabled` if both regions normally keep sending orders and the dashboard can wait for one to recover.
If Flink never receives a western order published later than 10:50, the 10:00–11:00 count and all later hourly counts stay open even as new eastern orders arrive.

With pushdown on or off, a direct copy to an append-only sink includes both the eastern 11:01 order and the delayed western 10:50 order.
The query `SELECT COUNT(*) FROM order_updates` has no time window to close, so the 10:50 order still increases the total.
If the Pub/Sub source table declares no `WATERMARK`, the pushdown setting has no effect.

The SQL below enables pushdown and sets a checkpoint interval so the source can acknowledge messages after a completed checkpoint covers them.

```sql
SET 'execution.checkpointing.interval' = '1 min';

CREATE TABLE order_updates (
  order_id STRING,
  published_at TIMESTAMP_LTZ(3) METADATA FROM 'publish-time' VIRTUAL,
  WATERMARK FOR published_at AS published_at - INTERVAL '5' SECOND
) WITH (
  'connector' = 'pubsub',
  'project' = 'my-project',
  'subscription' = 'orders-east;orders-west',
  'scan.parallelism' = '1',
  'format' = 'json',
  'scan.watermark-push-down.enabled' = 'true'
);

SELECT window_start, window_end, COUNT(*) AS order_count
FROM TABLE(TUMBLE(TABLE order_updates, DESCRIPTOR(published_at), INTERVAL '1' HOUR))
GROUP BY window_start, window_end;
```

The planner rejects a positive idle timeout when it pushes a declared watermark into the Pub/Sub source.
If the session sets a positive `table.exec.source.idle-timeout`, set `'scan.watermark.idle-timeout' = '0'` on this table to override it. [Pub/Sub watermark options][pubsub-watermarks]

## Choosing where BigQuery sink jobs run

Suppose your sink uses `'sink.write-method' = 'file-loads'` to load orders into `warehouse-prod.analytics.orders`, and your team runs its BigQuery jobs in `pipeline-prod`.
Set `'project' = 'warehouse-prod'` on the sink to select the destination table's project.
Set `'sink.parent-project' = 'pipeline-prod'` to submit the jobs there.
They use that project's quota, and BigQuery bills any on-demand query charges there.
Grant `bigquery.jobs.create` to the sink's identity on `pipeline-prod`, for example through the BigQuery Job User role (`roles/bigquery.jobUser`).
Give that identity the permissions to write the destination table in `warehouse-prod.analytics` as well. [BigQuery Job User][bq-job-user] · [File-load permissions][bq-file-loads]

In 1.4.0, `FILE_LOADS` used the BigQuery client's default project.
When the sink used `service-account-key-file`, the key file supplied that project.
Otherwise, you could set `GOOGLE_CLOUD_PROJECT` for the whole process.
On GKE with Workload Identity, for example, the client could pick up the cluster's project when the variable was unset.
If the sink lacked job permissions in that project, its first commit could fail with a 403 even though it could write to the destination dataset.
In 1.5.0 you can keep using the default if it already points to the intended job project, or set `sink.parent-project` separately on each sink.

The option applies to `FILE_LOADS` load, copy and query jobs, and to the query jobs a CDC sink submits when it manages a table's maximum staleness.
Those CDC queries default to the destination project.
Ordinary Storage Write API writes create no BigQuery jobs. [BigQuery sink options][bq-sink]

`FILE_LOADS` state written by 1.4.0, or by 1.5.0 with `sink.parent-project` unset, carries no job project.
When restoring either, use the project shown on an earlier load job from that run so the sink can find jobs it already submitted.
Restoring in another project can resubmit a completed load.
The retry fails if its staged files are gone and can append the rows twice if they remain.
To move future jobs, first set `sink.parent-project` to the original job project on 1.5.0 and take a checkpoint or savepoint.
Then restore from it with the new project. [File-load recovery][bq-file-loads]

For a time-partitioned table the sink creates, `'sink.table-create.require-partition-filter' = 'true'` makes BigQuery require a qualifying partition predicate on queries.
An existing table keeps its own setting.
For a CDC sink the planner rejects `true` because queries that must merge pending upserts can fail even with a partition filter.
For a full-cache lookup on a table with this requirement, `scan.row-restriction` can supply the partition predicate on every load. [BigQuery table creation][bq-creation] · [BigQuery lookup reference][bq-lookup]

## Upgrading from 1.4.0

1. **Choose the artifact for the cluster.** The Maven group is `io.github.flink-gcp`.
   Use `1.5.0` for Flink 2.2 or 2.3, and `1.5.0-1.20` for Flink 1.20 LTS.
   For Flink SQL, download a matching `flink-sql-connector-gcp-*` JAR for each connector the job uses. [Release downloads][release]
2. **Keep a savepoint taken with 1.4.0.** The release preserves existing public API signatures.
   For the Spanner and Bigtable change-stream sources and the BigQuery `FILE_LOADS` sink, use the pre-upgrade state to roll back.
   Version 1.4.x cannot read the state these three components write with 1.5.0.
   If a `HybridSource` switches to either change stream, schedule the stop after the switch and after any restarted reader has caught up through the earlier sources.
   Stop the running job with a savepoint.
   On a shared session cluster, stop each job this way before updating the connector in the image or `lib/`.
   Install the matching release on the SQL Client or Gateway and the cluster, then resubmit from the savepoints so Flink builds new job graphs.
   For a Flink Kubernetes Operator application deployment, both `upgradeMode: savepoint` and `upgradeMode: last-state` build a new job graph.
   A `last-state` upgrade normally reuses the latest checkpoint, and `savepoint` can fall back to a checkpoint for an unhealthy job with high availability enabled.
   If rollback is required, verify that a completed 1.4.0 savepoint is retained before upgrading with either mode. [Upgrade guide][upgrade] · [Change stream handoff][spanner-handoff] · [Operator upgrade modes][operator-upgrades]
3. **Preserve staged files for pending BigQuery loads.** Keep the staged Cloud Storage files for every pending 1.4.0 `FILE_LOADS` commit that used temporary tables.
   On the first restore, 1.5.0 reloads the staged files for work it still has to do, even if the old temporary tables survived.
   A destination whose final copy or terminal query already succeeded reattaches to that job.
   Keep the original temporary dataset and job project when restoring that state, and retain staged files for the longest outage the job should recover from.
   Before rolling back an append job, reconcile all rows written to BigQuery since the rollback savepoint, including rows that 1.4.0 wrote after it was taken.
   Restoring the older savepoint replays that input into new staged files and can append the rows twice. [File-load migration details][release] · [File-load recovery][bq-file-loads]

For a Pub/Sub job using `'scan.deserialization-failure-policy' = 'drop'`, the source now acknowledges a dropped delivery only after a completed checkpoint covers it.
That matters when a schema emits some rows from a message and then throws.
If the job fails before the checkpoint, Pub/Sub can redeliver the message and the job can recover those rows. [Release notes][release]

The full upgrade notes also cover unsigned protobuf values and nested schema validation in BigQuery, Bigtable emulator configuration, gRPC shutdown, and an upstream Flink issue affecting restores from unaligned checkpoints. [All upgrade changes and known issues][release]

[release]: https://github.com/flink-gcp/flink-connector-gcp/releases/tag/v1.5.0
[docs]: https://github.com/flink-gcp/flink-connector-gcp/tree/v1.5.0/docs/content
[previous]: https://blog.laughingman7743.org/posts/flink-connector-gcp-1-4-0/
[spanner-handoff]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/spanner/#one-keys-changes-across-a-partition-split-or-merge
[bigtable-handoff]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigtable/#one-row-keys-changes-across-a-partition-split-or-merge
[spanner-event-time]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/spanner/#event-time
[bq-cdc]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#change-data-capture
[bq-lookup]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#lookup
[firestore-cache]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/firestore/#full-lookup-cache
[datastore-cache]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/datastore/#full-lookup-cache
[pubsub-watermarks]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/pubsub/#watermarks-generated-in-the-source
[bq-sink]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#sink-options
[bq-job-user]: https://docs.cloud.google.com/bigquery/docs/access-control#bigquery.jobUser
[bq-file-loads]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigquery/#file-loads
[bq-creation]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#table-creation
[upgrade]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/#upgrading-the-connector
[operator-upgrades]: https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/managing/job-management/#upgrades
