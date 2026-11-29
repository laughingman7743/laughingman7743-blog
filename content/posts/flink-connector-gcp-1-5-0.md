+++
title = "Releasing flink-connector-gcp 1.5.0 with full-cache joins and new change stream defaults"
description = "Spanner and Bigtable now wait for a checkpoint at partition handoff. BigQuery, Firestore and Datastore gain full-cache joins, and Pub/Sub SQL gains per-split watermarks."
date = 2026-11-29T14:45:05+09:00
draft = false

[taxonomies]
tags = ["Flink", "GCP", "Spanner", "Bigtable", "BigQuery", "Firestore", "Datastore", "PubSub"]
+++

I have released **flink-connector-gcp 1.5.0**.
If a job reads Spanner or Bigtable change streams, a partition split or merge can now add a checkpoint's wait after upgrading from 1.4.0.
Flink SQL jobs can now join a stream to a cached BigQuery, Firestore or Datastore table and generate Pub/Sub watermarks per split.

[Release notes and SQL connector downloads][release] · [Version 1.5 documentation][docs] · [Previous release article][previous]

## Partition handoff in Spanner and Bigtable change streams

The Spanner and Bigtable connectors support change data capture (CDC) by reading change streams.
In 1.5.0 both sources normally wait for a Flink checkpoint to complete before reading a successor partition after a split or merge.

Suppose a job reads a Spanner change stream and uses an upsert sink that overwrites each order's status as updates arrive.
When an order changes from `paid` to `shipped` across a partition split, one Flink subtask reads `paid` from the parent and another reads `shipped` from the child.
In 1.4.0 the child could start while `paid` was still in a network buffer, so the sink could write `shipped` first and then overwrite it with `paid`.

A Spanner-to-BigQuery job that uses the BigQuery CDC sink must supply ordering metadata, which the sink writes as `_CHANGE_SEQUENCE_NUMBER`.
If `shipped` has the higher sequence number for that order, BigQuery keeps `shipped` even when `paid` arrives last. [BigQuery CDC ordering][bq-cdc]

With the default `'scan.change-stream.partition-handoff' = 'after-checkpoint'`, a waiting successor can start once a checkpoint taken after its parents finish has completed.
At an aligned checkpoint, a downstream operator that finishes its input before the barrier has already processed `paid` when the child starts.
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
Each load opens a read session on the table.
The planner rejects a lookup table configured with `scan.query`, `scan.materialize-views = true` or a fixed `scan.snapshot-time`.
The join column can be a top-level string such as `region_code` even if the table has no primary key.
If two rows carry the same code, an order joins to both. [BigQuery lookup reference][bq-lookup]

The reload schedule determines how soon a changed shipping zone appears and how much BigQuery reads.
With the default `FIXED_DELAY` schedule, the ten-minute countdown starts when the previous load finishes.
If loads are short relative to ten minutes, one join running on four TaskManagers reads about **1.15 TB per day** for a 2 GB projection (2 GB × 4 copies × about 144 loads).
A reload builds the new copy while the old copy serves orders, so each TaskManager needs room for both.
If a reload fails, subsequent lookups fail and the job must restart to load the table again.
On Flink 1.20.5 and 2.2.1, the project observed that a probe could see an empty cache just before Flink recorded a failed initial load.
For the left join above, that order gets `NULL` for `zone_name` even if its zone exists in BigQuery.
The loading TaskManagers need permission to read the table and to create read sessions in the parent project (`scan.parent-project` when set). [BigQuery lookup reference][bq-lookup]

Firestore and Datastore charge for the documents or entities read on each load.
A Firestore collection-group table can join on document path, and Datastore can join on an unindexed property because the cache reads the entities and builds its own index. [Firestore full cache][firestore-cache] · [Datastore full cache][datastore-cache]

## Keeping one Pub/Sub subscription from making another late

A Flink subtask can read both a busy subscription delivering current orders and another replaying yesterday's backlog.
By default, Flink SQL generates the watermark in an operator after the source.
A current order advances that watermark, and an event-time window can then discard the other subscription's older orders as late.
The following table assigns two existing subscriptions carrying JSON orders to one source subtask and opts into source-generated watermarks.

```sql
CREATE TABLE order_updates (
  order_id STRING,
  published_at TIMESTAMP_LTZ(3) METADATA FROM 'publish-time' VIRTUAL,
  WATERMARK FOR published_at AS published_at - INTERVAL '5' SECOND
) WITH (
  'connector' = 'pubsub',
  'project' = 'my-project',
  'subscription' = 'orders-live;orders-replay',
  'scan.parallelism' = '1',
  'format' = 'json',
  'scan.watermark-push-down.enabled' = 'true'
);
```

The source generates a watermark per split and the subtask takes the slowest split's watermark.
The backlog split can advance at its own pace.
A row that arrives out of order within its own split can still be late.
Once the replay subscription drains and goes quiet, the subtask's watermark cannot pass that split's last watermark until the replay subscription receives another row, even if live orders keep arriving.
Keep the default for this table if live windows must continue to close while the replay subscription is silent.
With pushdown enabled, the planner rejects a positive effective idle timeout.
If the session sets a positive `table.exec.source.idle-timeout`, set `'scan.watermark.idle-timeout' = '0'` on this table to override it. [Pub/Sub watermark options][pubsub-watermarks]

## Choosing where BigQuery sink jobs run

On GKE with Workload Identity, the BigQuery client can resolve the cluster's project even when the pipeline's identity has permission to create jobs only in the pipeline project.
Set `sink.parent-project` to the project where the sink should create jobs and grant the identity `bigquery.jobs.create` there.
That project supplies the job quota and pays for billable work such as a terminal query.
Ordinary batch loads and copies carry no on-demand charge.
The setting covers `FILE_LOADS` load, copy and query jobs, and the statements that set maximum staleness on CDC tables. [BigQuery sink options][bq-sink] · [File-load jobs and quotas][bq-file-loads]

When restoring 1.4.0 `FILE_LOADS` state, keep using the project where that run created its BigQuery jobs, even for loads directly into the destination table.
You can leave `sink.parent-project` unset if the client still resolves that project.
If you set the option, use the project ID from an earlier load job in that run.
For a job configured with `service-account-key-file`, this was the key file's project even if `GOOGLE_CLOUD_PROJECT` named another.
The old state carries no job project, so restoring in another project can resubmit a completed load.
The retry fails if its staged files are gone and can append the rows twice if they remain.
To move future jobs to another project, first take a checkpoint or savepoint on 1.5.0 with the original project explicitly set, then restore from it with the new setting. [File-load recovery][bq-file-loads]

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
[docs]: https://flink-gcp.github.io/flink-connector-gcp/1.5/
[previous]: https://blog.laughingman7743.org/posts/flink-connector-gcp-1-4-0/
[spanner-handoff]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/datastream/spanner/#one-keys-changes-across-a-partition-split-or-merge
[bigtable-handoff]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/datastream/bigtable/#one-row-keys-changes-across-a-partition-split-or-merge
[spanner-event-time]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/datastream/spanner/#event-time
[bq-cdc]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/bigquery/#change-data-capture
[bq-lookup]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/bigquery/#lookup
[firestore-cache]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/firestore/#full-lookup-cache
[datastore-cache]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/datastore/#full-lookup-cache
[pubsub-watermarks]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/pubsub/#watermarks-generated-in-the-source
[bq-sink]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/bigquery/#sink-options
[bq-file-loads]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/datastream/bigquery/#file-loads
[bq-creation]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/table/bigquery/#table-creation
[upgrade]: https://flink-gcp.github.io/flink-connector-gcp/1.5/docs/connectors/#upgrading-the-connector
[operator-upgrades]: https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/managing/job-management/#upgrades
