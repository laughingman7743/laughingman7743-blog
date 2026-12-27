CREATE TABLE generated_events (
  user_id INT,
  amount DOUBLE,
  payload STRING
) WITH (
  'connector' = 'datagen',
  'rows-per-second' = '${MESSAGES_PER_SECOND}',
  'number-of-rows' = '${MESSAGES}',
  'fields.payload.length' = '880'
);

CREATE TABLE events_topic (
  event_id STRING,
  user_id INT,
  amount DOUBLE,
  payload STRING
) WITH (
  'connector' = 'pubsub',
  'project' = '${PROJECT_ID}',
  'topic' = '${NAME}',
  'format' = 'json',
  'sink.batching.element-count-threshold' = '500',
  'sink.batching.request-byte-threshold' = '1 mb',
  'sink.batching.delay-threshold' = '20 ms',
  'sink.in-flight.max-messages' = '10000'
);

INSERT INTO events_topic
SELECT UUID(), user_id, amount, payload
FROM generated_events;
