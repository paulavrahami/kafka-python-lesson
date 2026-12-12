-- Local workshop credentials only. This is an external catalog: Doris reads
-- the same Iceberg metadata/data that Flink publishes, without an internal copy.
-- Doris 4.1.5: https://doris.apache.org/docs/4.x/lakehouse/metastores/iceberg-rest/
CREATE CATALOG IF NOT EXISTS lake PROPERTIES (
    'type' = 'iceberg',
    'iceberg.catalog.type' = 'rest',
    'iceberg.rest.uri' = 'http://polaris:8181/api/catalog',
    'warehouse' = 'workshop',
    'iceberg.rest.security.type' = 'oauth2',
    'iceberg.rest.oauth2.credential' = 'root:s3cr3t',
    'iceberg.rest.oauth2.server-uri' = 'http://polaris:8181/api/catalog/v1/oauth/tokens',
    'iceberg.rest.oauth2.scope' = 'PRINCIPAL_ROLE:ALL',
    'iceberg.rest.vended-credentials-enabled' = 'false',
    's3.endpoint' = 'http://minio:9000',
    's3.region' = 'us-east-1',
    's3.access_key' = 'labadmin',
    's3.secret_key' = 'labpassword123',
    'use_path_style' = 'true',
    'meta.cache.iceberg.table.ttl-second' = '0',
    'meta.cache.iceberg.schema.ttl-second' = '0'
)
