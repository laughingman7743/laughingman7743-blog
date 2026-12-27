# Pub/Sub to BigQuery with Flink on GKE

The files behind [Flink BigQuery connector on Kubernetes: 24,000 messages a second with free load jobs](https://blog.laughingman7743.org/posts/flink-bigquery-file-loads-kubernetes/).
A Flink SQL job reads JSON messages from Pub/Sub and writes them to BigQuery with the `FILE_LOADS` method of [flink-connector-gcp](https://github.com/flink-gcp/flink-connector-gcp).
A second job publishes generated messages, so you can try it without data of your own.

**These scripts create billed resources.**
Pub/Sub throughput is most of the cost: the default 30,000,000 messages of about 1 KB cost about 2.20 USD at list prices to publish and deliver.
Run `cleanup.sh` when you finish.

**Use a disposable test project, or check first that no resource has the names in `config.env`.**
`cleanup.sh` goes by those names, not by what `setup.sh` created, and deletes the resources with everything in them.

## Requirements

- A Google Cloud project with billing, and permission to create the resources and change its IAM policy
- `gcloud` (signed in, with `bq` and `gke-gcloud-auth-plugin`), `docker`, `kubectl`, `helm` and `envsubst`

## Run it

Set `PROJECT_ID` in `config.env`, then:

```sh
./setup.sh             # cluster, operator, image, Pub/Sub, bucket, dataset and permissions: about 10 minutes
./deploy.sh pipeline
./deploy.sh generator  # publishes for 20 minutes at the default settings
kubectl --kubeconfig kubeconfig get flinkdeployments,pods -n fileloads-blog
./verify.sh            # repeat until it reports that all events arrived
./cleanup.sh
```

`verify.sh` compares the number of events the generator publishes with the rows and the distinct event IDs in BigQuery.
The last events need one more checkpoint and load after the generator is `FINISHED`.
It assumes one complete generator run into an empty table.
Delivery from Pub/Sub is at least once, so there can be more rows than distinct events.

Running `./deploy.sh pipeline` again restarts the pipeline, normally from a new savepoint, which is also how you apply a changed setting.

To open the Flink UI:

```sh
kubectl --kubeconfig kubeconfig port-forward -n fileloads-blog service/pipeline-rest 8081
```

## Files

| Path | Purpose |
| --- | --- |
| `config.env` | Project, names, versions, message rate and flow-control limits |
| `Dockerfile` | Flink 2.3.1 with the two SQL connector JARs and the Cloud Storage plugin |
| `sql/` | The pipeline, the generator and the destination table |
| `k8s/` | One `FlinkDeployment` for each job |
| `setup.sh`, `deploy.sh`, `verify.sh`, `cleanup.sh` | The steps above |

If a step of `setup.sh` fails, the script waits for the cluster and the image before it exits, so `cleanup.sh` can delete them.

`cleanup.sh` lists what it will delete and asks before it starts: the cluster, topic, subscription, bucket, dataset, image repository and service account named by `config.env`, with everything in them, and the `kubeconfig` file in this directory.
It leaves the enabled APIs on.
