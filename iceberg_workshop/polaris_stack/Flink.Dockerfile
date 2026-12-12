# Same runtime and connector versions as notebook 02; bounded Maven retries
# keep transient rate limits/service failures from breaking the Polaris build.
FROM flink:1.20.3-scala_2.12-java17@sha256:6a2b771c073b523e43d72b46e338ce6cef25e969965444f6afe1b0bb15fa9772

USER root
# -nv preserves HTTP failures in the build log. Permanent errors such as 404
# fail immediately; only the listed transient HTTP statuses are retried.
# A .part file is moved into /lib only after a complete successful download.
RUN set -eu; \
    download() { \
      artifact="$1"; \
      destination="/opt/flink/lib/${artifact##*/}"; \
      wget -nv --tries=5 --waitretry=5 --timeout=45 --retry-connrefused \
        --retry-on-http-error=429,500,502,503,504 \
        -O "${destination}.part" \
        "https://repo.maven.apache.org/maven2/${artifact}"; \
      mv "${destination}.part" "${destination}"; \
    }; \
    mkdir -p /opt/flink/var/checkpoints /opt/flink/var/savepoints; \
    download org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar; \
    download org/apache/iceberg/iceberg-flink-runtime-1.20/1.9.2/iceberg-flink-runtime-1.20-1.9.2.jar; \
    download org/apache/iceberg/iceberg-aws-bundle/1.9.2/iceberg-aws-bundle-1.9.2.jar; \
    download org/apache/hadoop/hadoop-client-api/3.4.1/hadoop-client-api-3.4.1.jar; \
    download org/apache/hadoop/hadoop-client-runtime/3.4.1/hadoop-client-runtime-3.4.1.jar; \
    chown -R flink:flink /opt/flink/var
USER flink
