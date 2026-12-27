+++
title = "Flink BigQuery connector on Kubernetes: 24,000 messages a second with free load jobs"
description = "Use the Flink BigQuery connector to load Pub/Sub messages into BigQuery with free load jobs. Includes Kubernetes manifests, tuning and measured results."
date = 2026-12-27T18:16:32+09:00
authors = ["laughingman7743"]
draft = false

[taxonomies]
tags = ["Flink", "GCP", "BigQuery", "PubSub", "Kubernetes"]
+++

At work I run high-traffic Flink jobs that write to BigQuery with [flink-connector-gcp][connector], the open-source connector project I develop.
They use load jobs instead of the Storage Write API, so the rows arrive a few minutes late and BigQuery charges nothing for ingesting them.
If your data can wait that long, you can do the same.

My jobs at work use the DataStream API.
For this article I built a smaller example in Flink SQL that you can run yourself, on Google Kubernetes Engine (GKE) with the Flink Kubernetes Operator.
One TaskManager with 4 vCPUs and 16 GiB of memory moved about 24,500 messages of 1 KB per second from Pub/Sub to BigQuery.
All 30,000,000 generated events arrived, including through a restart from a savepoint.

The example uses connector version 1.7.0, and [its files][files] are in this blog's repository.
The sections below explain the settings that made the difference, what the run showed and how to repeat it.

## Why load jobs

BigQuery's Storage Write API costs $0.025 per GiB.
Loading files from Cloud Storage is free when the load job uses BigQuery's shared slot pool. [BigQuery pricing][bq-pricing]

At 25,000 messages of 1 KB per second, a job ingests about 84 GiB an hour.
The table compares list prices in `us-central1` for that hour, with no free tier applied.

| Item | USD per hour |
| --- | ---: |
| Storage Write API ingestion | 2.10 |
| Load jobs in the shared pool | 0.00 |
| Flink on GKE Autopilot: 5 vCPUs, 18 GiB and the cluster fee | 0.41 |
| Pub/Sub delivery to the job | 3.27 |

With load jobs, running Flink costs about a fifth of what the Storage Write API would charge for ingestion alone.
The Pub/Sub charge is the same either way, and publishing costs as much again.
The table leaves out the staged files in Cloud Storage, which exist for minutes, and storage in BigQuery. [GKE pricing][gke-pricing] · [Pub/Sub pricing][ps-pricing]

The trade is latency.
The connector's `FILE_LOADS` method stages compressed Avro files in Cloud Storage and submits a load job when a Flink checkpoint completes.
Rows become visible at the checkpoint interval, two minutes here, plus the time the load takes.

## The pipeline in SQL

The source table reads JSON messages and exposes the publish time.
`${...}` marks values that the example's `config.env` fills in.

```sql
CREATE TABLE events_subscription (
  event_id STRING,
  user_id INT,
  amount DOUBLE,
  payload STRING,
  publish_time TIMESTAMP_LTZ(3) METADATA FROM 'publish-time' VIRTUAL
) WITH (
  'connector' = 'pubsub',
  'project' = '${PROJECT_ID}',
  'subscription' = '${NAME}',
  'format' = 'json',
  'scan.flow-control.max-outstanding-element-count' = '1000000',
  'scan.flow-control.max-outstanding-request-bytes' = '1100 mb',
  'scan.parallel-pull-count' = '2',
  'scan.ack.min-duration-per-extension' = '5 min'
);
```

The sink needs a write method and a staging path.

```sql
CREATE TABLE events (
  event_id STRING,
  user_id INT,
  amount DOUBLE,
  payload STRING,
  publish_time TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'bigquery',
  'project' = '${PROJECT_ID}',
  'dataset' = '${DATASET}',
  'table' = 'events',
  'sink.parent-project' = '${PROJECT_ID}',
  'sink.write-method' = 'file-loads',
  'sink.file-loads.staging-path' = 'gs://${BUCKET}/staging'
);

INSERT INTO events
SELECT event_id, user_id, amount, payload, publish_time
FROM events_subscription;
```

Use version 1.7.0 or later of the BigQuery SQL JAR.
In earlier versions the default compression of staged files fails, and the job loads nothing. [Issue #2596][zstd-issue]

## Flow control decides the throughput

The Pub/Sub source acknowledges a message only after a checkpoint that covers it completes.
Until then the message counts against the subscriber's flow-control limits, which default to 1,000 messages and about 100 MB for each reader.
With a two-minute checkpoint interval, a reader that has taken its 1,000 messages waits for the next checkpoint before it takes more.

I ran the same job with those defaults for about four minutes while 25,000 messages a second were being published.
Each two-minute checkpoint covered 4,000 messages, 1,000 for each of the four readers.
That is about 33 messages a second, and the TaskManager's CPU was almost idle.

To size the limits, multiply the rate each reader has to sustain by the checkpoint interval plus the time a checkpoint takes.
Allowing 130 seconds:

```text
25,000 messages/s ÷ 4 readers × 130 s ≈ 812,000 messages per reader
812,000 messages × 1 KB            ≈ 812 MB per reader
```

I set 1,000,000 messages and 1,100 MB, which leaves room to catch up after a restart.

These messages stay on the heap.
In a local test, each took about 760 bytes on top of its body, so the four readers together need about 6 GB for 812,000 messages each.
A larger message rate or a longer checkpoint interval needs more memory in proportion.

The last two source options keep that many outstanding messages manageable.
`scan.parallel-pull-count` opens two streams for each reader.
`scan.ack.min-duration-per-extension` makes the client extend each message's acknowledgement deadline by at least five minutes at a time, so it sends fewer extension requests while messages wait for a checkpoint. [Subscriber tuning][tuning]

## The Kubernetes manifest

The operator runs the job from a `FlinkDeployment`.
This is the part that matters for sizing and recovery:

```yaml
spec:
  flinkVersion: v2_3
  serviceAccount: flink
  flinkConfiguration:
    execution.checkpointing.interval: 2 min
    execution.checkpointing.timeout: 10 min
    execution.checkpointing.dir: gs://${BUCKET}/checkpoints
    execution.checkpointing.savepoint-dir: gs://${BUCKET}/savepoints
    high-availability.type: kubernetes
    high-availability.storageDir: gs://${BUCKET}/ha
    taskmanager.numberOfTaskSlots: "4"
    # The job keeps its state on the heap, so it needs no managed memory.
    taskmanager.memory.managed.size: "0"
    # Direct memory for the Pub/Sub client's gRPC buffers. Flink's default is 0.
    taskmanager.memory.task.off-heap.size: 1g
  jobManager:
    resource:
      cpu: 1
      memory: 2g
  taskManager:
    resource:
      cpu: 4
      memory: 16g
  job:
    jarURI: local:///opt/flink/lib/flink-table-runtime-2.3.1.jar
    entryClass: org.apache.flink.table.runtime.application.SqlDriver
    args: ["--scriptUri", "file:///opt/flink/sql/pipeline.sql"]
    parallelism: 4
    upgradeMode: savepoint
```

**No Java project.** `SqlDriver` ships with Flink and runs a SQL script as an application.
The image adds only the two connector JARs and Flink's Cloud Storage plugin, and the script comes from a ConfigMap.

**Heap.** By default Flink reserves part of the process for managed memory, which this job doesn't use.
Setting it to zero left a 12.2 GiB heap for the waiting messages.

**Off-heap memory.** The Pub/Sub client receives messages over gRPC, which buffers them in direct memory outside the heap.
Flink caps the JVM's direct memory at the sum of three settings: network memory, framework off-heap memory and task off-heap memory.
Here that is about 1.5 GiB, 128 MiB and 1 GiB.
Flink's own network buffers fill the first, and `taskmanager.memory.task.off-heap.size` defaults to zero, so without it gRPC would have to fit in the 128 MiB it shares with the framework.

In a local test with four subscribers set up like this job's, receiving messages as fast as they could took up to 133 MiB of direct memory.
That leaves nothing for the rest of the process.
I set 1 GiB to leave plenty of room and didn't look for the smallest value that works.
If a TaskManager fails with `OutOfMemoryError: Direct buffer memory`, raise this setting rather than the heap. [Flink memory configuration][flink-memory]

**Checkpoint interval.** Two minutes is the shortest interval the sink accepts by default.
At that rate the job submits 720 load jobs a day, within BigQuery's limit of 1,500 for one table. [BigQuery quotas][quotas]

**Credentials.** The Kubernetes service account acts as a Google service account through Workload Identity Federation, so there is no key file.
It can read the subscription, write to the dataset and bucket, and create BigQuery jobs. [`setup.sh`][setup] has the exact roles.

## What the run showed

I ran it on 2026-12-27 on GKE Autopilot in `us-central1`, with Flink 2.3.1 and operator 1.16.1.
A separate Flink job published the events, 30,000,000 in a little over 21 minutes.
These figures come from samples taken every 30 seconds over the 13 minutes of steady load before the restart.

| Measurement | Result |
| --- | ---: |
| Throughput | about 24,500 messages/s |
| TaskManager CPU, average and maximum | 2.9 and 3.4 vCPUs |
| Heap in use, average and maximum | 5.4 and 7.8 GiB of 12.2 GiB |
| TaskManager container memory, maximum | 14.2 GiB of 16 GiB |
| Garbage collection time | 3.9% |
| Checkpoint duration | under 1 s |
| Load job duration | 13 to 36 s |
| Age of the newest row in BigQuery | 21 to 141 s |

Every load job in the run succeeded.
The shared slot pool makes no throughput promise, and the spread in load times shows it.

### Restarting from a savepoint

With messages still arriving, I redeployed the job so that the operator would stop it with a savepoint and start a new one from it.
The job was running again within two minutes.
It then worked through the backlog at up to about 58,000 messages a second, more than twice the steady rate.
That speed is only for catching up.
Four readers holding at most a million messages each can take four million per two-minute checkpoint, so these limits cap a sustained rate at about 33,000 messages a second.

### Counting the rows

| Count | Rows |
| --- | ---: |
| Events generated | 30,000,000 |
| Distinct event IDs in BigQuery | 30,000,000 |
| Rows in BigQuery | 30,110,949 |

The counts leave out 3,503,536 rows from an earlier trial of a slower generator, which all arrived once.

Nothing was lost, and 110,949 rows (0.37%) were duplicates.
In 37 of them the two copies had different publish times, so the publisher had sent the event twice.
The other 110,912 had the same stored publish time.
That is consistent with Pub/Sub delivering a message twice, but I didn't record Pub/Sub message IDs and haven't established the cause.
All but 17 of them were published within about 70 seconds around the savepoint.
Some were published after the savepoint completed, so acknowledgements lost during the stop can't explain them all.
A second restart later in the run, with the source's [restore deduplication][dedup] turned on, produced no such rows, but that option had suppressed nothing either.

Pub/Sub delivers at least once, and `FILE_LOADS` can't recognise a message that arrives again after its row was committed.
If duplicates matter, give each event an ID and remove repeats in a query or a scheduled job:

```sql
SELECT *
FROM `my-project.fileloads_blog.events`
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY publish_time) = 1;
```

## Run it yourself

[The example directory][files] creates the cluster, installs the operator and runs both jobs.

**Use a disposable test project, or check first that no resource has the names in `config.env`.**
`cleanup.sh` goes by those names, not by what `setup.sh` created.
It deletes the resources with everything in them, including the whole BigQuery dataset and the bucket.

Set your project ID in `config.env`, then:

```sh
./setup.sh
./deploy.sh pipeline
./deploy.sh generator
./verify.sh    # repeat until it reports that all events arrived
./cleanup.sh
```

My run took a little under an hour from creating the first resource to deleting the last.
At list prices, publishing and delivering 30,000,000 messages costs about $2.20, and the cluster costs less than $1 for the hour.

The pipeline's settings are the ones I measured.
After the run I tuned the load generator, as the next section describes, added checks to the scripts and narrowed the bucket's cleanup rule.

## Tuning the load generator

My generator was the first bottleneck.
With the publisher's default settings, one TaskManager with 4 vCPUs used all of its CPU to publish about 13,500 messages a second.
I raised it to three TaskManagers for the run, which reached the target but was the wrong fix.

The Pub/Sub client sends a batch when it holds 100 messages or 1,000 bytes, or after 1 ms, whichever comes first.
A message of about 1 KB fills a batch by itself, so the generator was making one request for each message.
The example now lets batches grow:

```sql
'sink.batching.element-count-threshold' = '500',
'sink.batching.request-byte-threshold' = '1 mb',
'sink.batching.delay-threshold' = '20 ms',
'sink.in-flight.max-messages' = '10000'
```

The last option is flow control on the publishing side.
Each writer subtask stops accepting rows when 1,000 messages, the default, are waiting for Pub/Sub to confirm them.
That caps a subtask at 1,000 messages per round trip, so it starts to matter once batching has freed the CPU.
`sink.in-flight.max-bytes` caps the same messages by size, at 64 MiB by default. [Publisher options][publisher]

After the run I compared the settings on my workstation, with a TaskManager limited to 4 vCPUs and a stand-in for Pub/Sub that confirms each request after 30 ms.
I raised the generator's rate limit to 200,000 messages a second so that it wouldn't be the constraint.

| Publisher settings | Messages/s | Requests/s | vCPUs used |
| --- | ---: | ---: | ---: |
| Defaults | 20,500 | 20,500 | 4 |
| Larger batches | 100,000 | 215 | 2.5 |
| Larger batches and 10,000 in flight | 147,000 | 310 | 4 |

The rates on GKE will differ, but batching removed the bottleneck by a wide margin, so the example's generator runs in one TaskManager.
In the same local setup it held the target of 25,000 messages a second with about 0.6 vCPU.
I haven't repeated the GKE run with it.
The same options apply to any Flink job that publishes small messages at a high rate.

## When to choose something else

Use the Storage Write API methods if rows have to be visible within seconds.
They need no staging bucket, and the first 2 TiB a month are free, so below that volume load jobs save nothing on ingestion.

This run covers one table, one TaskManager and small rows.
I didn't measure larger clusters or Spot capacity.
For a single table that outgrows one load job, [version 1.6.0 added parallel loads][parallel].

## Try it with your own data

To try this on your own topic, start from the example and change the table columns, the topic and the flow-control limits.
If you write Flink jobs in Java, the DataStream API has the same `FILE_LOADS` method. [BigQuery DataStream connector][datastream]
Questions and bug reports are welcome in the [issue tracker][issues].

[connector]: https://github.com/flink-gcp/flink-connector-gcp
[datastream]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/bigquery/
[issues]: https://github.com/flink-gcp/flink-connector-gcp/issues
[files]: https://github.com/laughingman7743/laughingman7743-blog/tree/main/examples/flink-bigquery-file-loads
[setup]: https://github.com/laughingman7743/laughingman7743-blog/blob/main/examples/flink-bigquery-file-loads/setup.sh
[bq-pricing]: https://cloud.google.com/bigquery/pricing
[gke-pricing]: https://cloud.google.com/kubernetes-engine/pricing
[ps-pricing]: https://cloud.google.com/pubsub/pricing
[flink-memory]: https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/memory/mem_setup_tm/
[quotas]: https://docs.cloud.google.com/bigquery/quotas#load_jobs
[zstd-issue]: https://github.com/flink-gcp/flink-connector-gcp/issues/2596
[tuning]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#tuning
[publisher]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#publisher-options
[dedup]: https://flink-gcp.github.io/flink-connector-gcp/docs/connectors/datastream/pubsub/#restore-deduplication
[parallel]: https://blog.laughingman7743.org/posts/flink-connector-gcp-1-6-0/
