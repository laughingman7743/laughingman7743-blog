+++
title = "Releasing flink-connector-gcp 1.6.0 with parallel BigQuery loads and regional endpoints"
description = "You can now tune the size of BigQuery load jobs to process files for the same table in parallel. The release also adds regional endpoints and Pub/Sub tracing."
date = 2026-12-13T21:50:36+09:00
updated = 2026-12-27T17:17:33+09:00
authors = ["laughingman7743"]
draft = false

[taxonomies]
tags = ["Flink", "GCP", "BigQuery", "PubSub", "Bigtable", "Spanner", "CloudTasks"]
+++

I have released **flink-connector-gcp 1.6.0**.
If one load job can't keep up with writes to a BigQuery table, the `FILE_LOADS` sink can now split the work across smaller jobs that run in parallel.

This release also adds regional and Private Service Connect endpoints across the connectors, Bigtable authorized views and Pub/Sub tracing.

[Release notes and SQL connector downloads][release] · [Version 1.6 documentation][docs] · [Previous release article][previous]

Links below to individual documentation pages open the latest release, which may describe later changes.

## Why one busy table fell behind

Suppose a Flink job reads order events from Pub/Sub and appends them to one BigQuery table using `FILE_LOADS`.
Adding writers lets Flink upload more files to Cloud Storage in parallel.
When a checkpoint completes, the sink normally loads the files for that table in a single BigQuery job.
The next checkpoint cannot complete until that job finishes. [BigQuery file loads][loads]

In [the job that prompted this change][issue], tens of thousands of rows arrived every second for one table, more than a single load job could handle.
As the backlog grew, each checkpoint had more rows to load.
Across four consecutive loads, the total size of the staged files per load rose from about 10 GB to about 40 GB.
Load time grew from about 40 seconds to just over three minutes.

The Pub/Sub source acknowledges a message only after Flink completes a checkpoint that covers it.
A slow load can therefore delay acknowledgements for newer messages, leaving them outstanding in the subscription. [Pub/Sub delivery guarantees][acks]

In 1.6.0, lowering the byte budget per load job lets BigQuery load several groups of files for the same table at once.

## Choosing how much to load at once

A separate benchmark compared six ways to append the same 32 GiB of staged Avro files to a table.
It followed the sequence of requests the sink sends to BigQuery.
A single job loaded the files directly into the destination.
In the parallel runs, each job loaded its share of the files into a temporary table.
Once all the loads succeeded, one copy job appended the rows to the destination, so the table still saw one modification.

The table shows median times over five rounds in the shared slot pool in `us-central1`.
The timings cover the loads, including temporary table setup and the final copy where needed.
They exclude schema reconciliation and cleanup. [Benchmark and timing breakdown][measurement]

| Load jobs | GiB per job | Elapsed time |
| ---: | ---: | ---: |
| 1 | 32 | 69.3 s |
| 2 | 16 | 45.9 s |
| 4 | 8 | 28.9 s |
| 8 | 4 | 23.7 s |
| 16 | 2 | 38.0 s |
| 32 | 1 | 43.8 s |

BigQuery gave the parallel loads more slots than a single load.
The sink creates temporary tables and submits jobs one at a time, so each extra job adds setup work.
With 16 or 32 jobs, both table setup and the loads as a group took longer than with eight.

The shared pool offers no throughput guarantee.
The single load here processed about 500 MB/s, compared with roughly 200 MB/s in the original job.

With a Standard reservation that could scale to 100 slots, the median over three rounds fell from about 109 seconds for one job to 59 seconds for eight.
The shared pool was faster at every job count tested in both settings.

If one load dominates the commit time for a busy table, I would start by measuring four to eight jobs with your own data. [File load tuning and reservation results][loads]

### Setting the budget in Flink SQL

> **Update for 1.7.0:** Run this example with the 1.7.0 SQL JARs.
> With the 1.6.0 BigQuery SQL JAR it fails with `UnsatisfiedLinkError` before loading any rows, because the native library for the default Zstandard compression doesn't work in that JAR.
> [Version 1.7.0][release-1-7-0] fixes this, so the default compression works.
> If you have to stay on 1.6.0, add `'sink.file-loads.avro-compression' = 'none'` to `order_history`.
> The plain `flink-connector-gcp-bigquery` artifact is not affected. [Issue and test results][zstd-issue]

Suppose the order pipeline stages about 32 GiB for `order_history` per checkpoint.
With `sink.file-loads.max-load-job-bytes` set to `'4 gb'`, the sink groups those files into roughly eight jobs with a budget of 4 GiB each.

The example uses the [`flink-sql-connector-gcp-pubsub` and `flink-sql-connector-gcp-bigquery` JARs][release] and expects one JSON order event per Pub/Sub message.
Replace the project, subscription, dataset, table and staging bucket with your own.

```sql
SET 'execution.checkpointing.interval' = '3 min';

CREATE TABLE order_events (
  event_id STRING,
  order_id STRING,
  event_type STRING,
  payload STRING
) WITH (
  'connector' = 'pubsub',
  'project' = 'my-project',
  'subscription' = 'order-events',
  'format' = 'json'
);

CREATE TABLE order_history (
  event_id STRING,
  order_id STRING,
  event_type STRING,
  payload STRING
) WITH (
  'connector' = 'bigquery',
  'project' = 'my-project',
  'dataset' = 'analytics',
  'table' = 'order_history',
  'sink.parent-project' = 'my-project',
  'sink.write-method' = 'file-loads',
  'sink.file-loads.staging-path' = 'gs://my-staging-bucket/orders',
  'sink.file-loads.max-load-job-bytes' = '4 gb'
);

INSERT INTO order_history
SELECT event_id, order_id, event_type, payload
FROM order_events;
```

The sink groups whole files, so even with a 4 GiB budget a 5 GiB file loads in a job of its own.
The budget ranges from 1 GiB to 11 TiB and defaults to 11 TiB, the limit in 1.5.0.
The separate limit of 10,000 files per load still applies. [BigQuery sink options][sink]

**Subscriber capacity.** The example keeps the default limits of 1,000 outstanding messages and about 100 MB per subscriber.
With small events, the subscriber can stop pulling long before the job stages 4 GiB.
Size `scan.flow-control.*` for the messages and bytes each reader can handle over a checkpoint interval plus the time the checkpoint takes.
Check that the TaskManagers have enough heap. [Subscriber tuning][tuning]

**Permissions.** To split a load, the job needs to create and update temporary tables, write to them and read them back.
With `bigquery.tables.delete`, the sink can remove them immediately.
Otherwise they expire automatically.
By default the sink uses the destination dataset, `analytics` here.
To use a separate dataset, set `sink.file-loads.temp-dataset` to one in the same BigQuery location.
The job also needs `bigquery.jobs.create` in the project selected by `sink.parent-project`. [File load permissions][loads]

**Quotas.** The example's three-minute interval clears the sink's default two-minute minimum, but intervals under five minutes trigger a quota warning.
At one nonempty commit every three minutes, splitting each load eight ways would use 3,840 load jobs and 480 copy jobs per day.
Only the 480 copies would modify `order_history`.
Check the project's [BigQuery quotas][quotas] before lowering the budget.

## Where the time goes after BigQuery finishes

After the last BigQuery job finishes, the sink still has to detect completion and delete the staged files.
Version 1.6.0 can shorten both waits even if you keep the original 11 TiB budget.

**Polling.** The sink now checks each job before sleeping, so it can move on immediately if that job has already finished.
The default maximum wait between checks fell from 30 seconds to five seconds.
This means more `jobs.get` calls for long jobs.
If BigQuery throttles a poll with `403 rateLimitExceeded`, the client does not retry it and the commit fails.
If each commit writes to many tables, consider raising `sink.file-loads.load-job-poll.max-backoff` to reduce the request rate. [Polling changes][release]

**Cleanup.** In a separate test, deleting 1,000 staged files from Cloud Storage took 61 to 71 seconds with one batch in flight at a time.
With eight concurrent batches, the new default, the same cleanup took about 10 seconds. [Polling and cleanup measurements][commit-design]

The sink waits for cleanup by default.
Set `'sink.file-loads.background-staging-delete.enabled' = 'true'` to let a commit finish while its files are being deleted.
If cleanup is still running when the next commit's BigQuery jobs finish, that commit waits.
Watch `pendingStagingFileDeletions` for work still in progress and `stagingFilesNotDeleted` for deletions the committer couldn't confirm.

Use a lifecycle rule on a dedicated staging bucket to remove files left behind after failures.
Object age starts when the writer creates the file, so allow for the longest outage you need to recover from and the time to finish loading after a restore.
Restoring a checkpoint cannot bring back a file the rule has already deleted. [Staging and recovery][loads]

## Routing requests to regional endpoints

Every connector can now use a regional or Private Service Connect endpoint over TLS with the job's usual credentials.
For the order pipeline, suppose the BigQuery dataset and staging bucket are in `us-central1`.
Assume the Pub/Sub topic's message storage policy allows that region and enforces the restriction in transit.
Add these options to the corresponding `WITH` clauses to route the clients' data requests to regional endpoints.

| Flink table | Option | Value |
| --- | --- | --- |
| `order_events` | `endpoint` | `pubsub.us-central1.rep.googleapis.com` |
| `order_history` | `rest-endpoint` | `bigquery.us-central1.rep.googleapis.com` |
| `order_history` | `sink.file-loads.staging-endpoint` | `storage.us-central1.rep.googleapis.com` |

The sink uses the BigQuery REST API for jobs and table metadata and the Cloud Storage API for staging.
Setting only one of the two endpoints for `order_history` fails during planning.
BigQuery's `endpoint` option selects the Storage Read and Write API host, which this sink never calls. [BigQuery endpoints][bq-endpoints] · [Pub/Sub endpoints][ps-endpoints]

Regional Cloud Storage endpoints refuse batch requests.
With a staging endpoint, the sink sends one delete request per object, so the batch cleanup timings above no longer apply.

The network still needs to allow the requests that obtain access tokens.
The staging endpoint controls the connector's requests to Cloud Storage.
BigQuery makes its own reads of the staged files when it runs a load job.

The connector accepts custom hostnames for Private Service Connect, so whoever sets an endpoint chooses where the job sends its access token.
In local tests, an `OPTIONS` hint on an `INSERT` target reached the sink even with `table.dynamic-table-options.enabled` set to `false`.
If your SQL gateway runs queries under a shared identity, check endpoints in both table definitions and hints against an allowlist before submitting the SQL to Flink. [Endpoint configuration][bq-endpoints]

## Pub/Sub in the order pipeline

### What a subscriber trace shows

The subscriber's `process` span ends when the source acknowledges the message or returns it for redelivery.
In the order pipeline, that span can include time spent waiting for a checkpoint while BigQuery loads the previous batch.
If the span is long, check the checkpoint history before investigating the JSON decoder.

When both clients have tracing enabled, the publisher puts trace context into the message and the subscriber can continue the trace.
Flink doesn't automatically carry that context through the operators to the BigQuery sink.

The bundled `flink-sql-connector-gcp-pubsub` JAR in the example rejects the tracing option at planning time.
To trace the subscriber, replace that JAR with the plain `flink-connector-gcp-pubsub` artifact and its dependencies, attach an OpenTelemetry Java agent to the TaskManagers and set `'opentelemetry-tracing.enabled' = 'true'` on `order_events`.
DataStream jobs can call `enableOpenTelemetryTracing()` on the source or sink builder.
The SDK keeps recorded spans in memory until they end, so account for sampling and the number of unacknowledged messages when sizing the TaskManager heap. [OpenTelemetry tracing][tracing]

### Compressing publish requests

A job that publishes these JSON events can also enable gzip with `'sink.compression.enabled' = 'true'`.
The publisher compares the size of a whole publish request with `sink.compression.bytes-threshold`, so several small messages batched together can qualify.
Compression can save network bandwidth at the cost of publisher CPU.
Pub/Sub charges stay the same. [Publisher options][publisher] · [Google's compression guide][compression]

### Restoring a large subscription

A job can fail after a checkpoint completes but before the source acknowledges the messages it covers.
With `scan.restore-deduplication.enabled` turned on, the source saves message IDs to suppress matching redeliveries after a restore.
With ordering disabled, every reader of the subscription needs a copy of that list.

In 1.5.0, sending a large list to every reader at once could delay heartbeats long enough to trigger another restart.
In 1.6.0 the coordinator sends the IDs in batches and each reader can start consuming once it has its own list.
Raising `scan.restore-deduplication.max-batches-in-flight` above the default of 32 lets more readers receive batches at once, but puts more traffic on the same RPC gateway that carries the heartbeats. [Restore deduplication][restore]

## Looking up a shipping zone through a Bigtable authorized view

Suppose a shipping job needs each customer's delivery zone, and the same Bigtable row also contains a phone number.
An **authorized view** can expose just the `zone` qualifier in the `delivery` family for row keys starting with `shop1#`.
Grant the job read access to the view and declare only the row key and the exposed column in the Flink lookup table.
Keep `'table' = 'customers'` and add `'authorized-view-id' = 'shop1-shipping'`.
The lookup goes through the view, so the job needs no read grant on the underlying table.
If the identity has only the view grant, turn off the default Cloud Monitoring export with `'client-metrics.export-to-cloud-monitoring' = 'false'` or grant `monitoring.timeSeries.create` on the project separately. [Bigtable authorized views][views]

A job with write access to the view can update the zone.
Bigtable rejects a whole-row delete through a view, even for a row whose key starts with `shop1#`.
Check whether the input changelog can contain deletes before using the view for a SQL sink.
The connector also rejects a view with change streams, automatic table creation, SQL aggregate writes or exactly-once delivery. [Bigtable SQL options][bt-options]

## Other changes for SQL jobs

- **BigQuery column defaults.** Suppose a BigQuery column `currency` defaults to `'USD'`, and the Flink table declares that column.
  With the Storage Write API default stream, `'sink.default-stream.missing-value-interpretations' = 'currency:default-value'` lets a Flink `NULL` use that default.
  An explicit `'EUR'` still arrives as `'EUR'`.
  Leaving the column out of the Flink schema altogether already allowed BigQuery to fill it. [Column defaults][defaults]
- **Spanner directed reads.** A shipping job can use `directed-read` to send lookups to a read-only replica near the job.
  Check that the instance actually has a replica in the requested region.
  Spanner can serve a read elsewhere without reporting an invalid location. [Directed reads][directed]
- **Cloud Tasks retries.** Setting `task.retry.max-attempts` on a sink replaces the queue's entire dispatch retry configuration for the tasks it creates.
  If the queue uses a custom minimum backoff, set `task.retry.min-backoff` too or Cloud Tasks will use its own default for that field.
  The connector's retries when creating a task are separate. [Task retry configuration][retries]

## Upgrading from 1.5.0

1. **Check Bigtable change-stream deserializers.** A `MergeToCell` on an Int64 Sum family could fail the 1.5.0 source inside the client library.
   The source now delivers the encoded accumulator as `BytesValue`.
   Handle the new `BigtableChangeStreamMutation.ValueType.BYTES` case in switches and review casts that assume one of the three previous value types.
   In the SQL envelope, both `BYTES` and `RAW_VALUE` use `bytes_value`, so check `value_type` to tell them apart. [Change stream records][bt-stream] · [SQL envelope][bt-sql]
2. **Stop the job with a savepoint and keep it.** On a shared session cluster, stop each job this way before changing the connector in `lib/`.
   Keep the 1.5.0 savepoints because 1.5.x cannot restore the `FILE_LOADS` commit records written by 1.6.0.
3. **Install the matching JARs and restore from the savepoints.** Use `io.github.flink-gcp` artifacts at `1.6.0` for Flink 2.2 and 2.3, or `1.6.0-1.20` for Flink 1.20 LTS.
   Update both the SQL Client or Gateway and the cluster, restart the processes that load the JARs from `lib/`, then resubmit each job from its savepoint so Flink builds a new job graph. [Downloads][release] · [Upgrade guide][upgrade]

Each pending `FILE_LOADS` commit now records its load budget because regrouping the files on recovery could change the job IDs used to find earlier attempts.
Version 1.6.0 uses the original 11 TiB budget for pending work from 1.5.0, even if the new job sets 4 GiB.
The new budget applies to files staged after the upgrade. [File load recovery][loads]

### Rolling back the order pipeline

Suppose Flink completes a checkpoint that covers an order the job processed after the upgrade.
The source acknowledges the message, but the BigQuery load that includes the order fails.
Restoring from that checkpoint on 1.6.0 lets the committer retry the load.
The 1.5.0 savepoint taken before the upgrade has no record of that load.
Restoring it won't rewind the Pub/Sub subscription, so the order can be missing from `order_history`.

Before rolling back, account for pending loads and finish them on 1.6.0 where possible.
Changing the source's start position on a restore won't trigger a seek.
If the job owns the subscription and the subscription or topic retained the acknowledged messages, an operator can [seek the subscription to a timestamp][seek] before the missing orders were published.
A seek affects every consumer of the subscription.
Reconcile the replayed `event_id` values against `order_history` because replaying an event that already reached the table can append it twice. [Pub/Sub replay and retention][replay] · [BigQuery recovery][recovery]

The [full release notes][release] also cover BigQuery batch query priority, Bigtable microsecond timestamps and known Flink recovery issues.

[release]: https://github.com/flink-gcp/flink-connector-gcp/releases/tag/v1.6.0
[release-1-7-0]: https://github.com/flink-gcp/flink-connector-gcp/releases/tag/v1.7.0
[zstd-issue]: https://github.com/flink-gcp/flink-connector-gcp/issues/2596
[docs]: https://github.com/flink-gcp/flink-connector-gcp/tree/v1.6.0/docs/content
[previous]: https://blog.laughingman7743.org/posts/flink-connector-gcp-1-5-0/
[acks]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#delivery-guarantees
[loads]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigquery/#file-loads
[issue]: https://github.com/flink-gcp/flink-connector-gcp/issues/2429
[measurement]: https://github.com/flink-gcp/flink-connector-gcp/issues/2429#issuecomment-7559008045
[sink]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#sink-options
[tuning]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#tuning
[quotas]: https://docs.cloud.google.com/bigquery/quotas#load_jobs
[commit-design]: https://github.com/flink-gcp/flink-connector-gcp/blob/v1.6.0/docs/adr/0018-file-loads-commits-deterministic-load-jobs-in-the-committer.md
[bq-endpoints]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigquery/#regional-and-private-endpoints
[ps-endpoints]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#regional-and-private-endpoints
[tracing]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#opentelemetry-tracing
[publisher]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#publisher-options
[compression]: https://docs.cloud.google.com/pubsub/docs/compress-messages
[restore]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#restore-deduplication
[replay]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#start-position
[seek]: https://docs.cloud.google.com/pubsub/docs/replay-message
[views]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigtable/#authorized-views
[bt-options]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigtable/#options
[defaults]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigquery/#column-default-values
[directed]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/spanner/#directed-reads
[retries]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/cloudtasks/#task-retry-configuration
[bt-stream]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigtable/#change-streams-source
[bt-sql]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/table/bigtable/#change-streams
[recovery]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigquery/#delivery-guarantees-and-state
[upgrade]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/#upgrading-the-connector
