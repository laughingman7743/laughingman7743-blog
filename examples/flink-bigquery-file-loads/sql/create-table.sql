CREATE TABLE `${PROJECT_ID}.${DATASET}.events` (
  event_id STRING,
  user_id INT64,
  amount FLOAT64,
  payload STRING,
  publish_time TIMESTAMP
)
PARTITION BY DATE(publish_time);
