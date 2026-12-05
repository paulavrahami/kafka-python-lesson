FROM flink:1.20.3-scala_2.12-java17@sha256:6a2b771c073b523e43d72b46e338ce6cef25e969965444f6afe1b0bb15fa9772

USER root
# These are connector/runtime bundles, not a collection of unshaded Iceberg modules.
# Hadoop client classes are required by FlinkCatalogFactory even for a REST catalog.
RUN mkdir -p /opt/flink/var/checkpoints /opt/flink/var/savepoints && \
    wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar && \
    wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.2/iceberg-flink-runtime-1.20-1.9.2.jar && \
    wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar && \
    wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar && \
    wget -q -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar && \
    chown -R flink:flink /opt/flink/var
USER flink
