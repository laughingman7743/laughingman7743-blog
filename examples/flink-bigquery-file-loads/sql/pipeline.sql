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
  'scan.flow-control.max-outstanding-element-count' = '${MAX_OUTSTANDING_MESSAGES}',
  'scan.flow-control.max-outstanding-request-bytes' = '${MAX_OUTSTANDING_BYTES}',
  'scan.parallel-pull-count' = '2',
  'scan.ack.min-duration-per-extension' = '5 min'
);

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
