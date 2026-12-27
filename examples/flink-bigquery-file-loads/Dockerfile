FROM flink:2.3.1-java17
ARG CONNECTOR_VERSION=1.7.0
ARG MAVEN=https://repo1.maven.org/maven2/io/github/flink-gcp
ENV ENABLE_BUILT_IN_PLUGINS=flink-gs-fs-hadoop-2.3.1.jar
ADD --chown=flink:flink --chmod=644 \
  ${MAVEN}/flink-sql-connector-gcp-pubsub/${CONNECTOR_VERSION}/flink-sql-connector-gcp-pubsub-${CONNECTOR_VERSION}.jar \
  ${MAVEN}/flink-sql-connector-gcp-bigquery/${CONNECTOR_VERSION}/flink-sql-connector-gcp-bigquery-${CONNECTOR_VERSION}.jar \
  /opt/flink/lib/
