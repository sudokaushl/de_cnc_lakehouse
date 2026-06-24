# Polaris + Iceberg + MinIO + Spark Lakehouse — Learnings & Setup Guide

---

## Architecture

```
User / PySpark Session
        │
        ▼
Polaris (Catalog)  ←──── OAuth2 auth ────┐
        │                                 │
        ▼                                 │
MinIO (S3-compatible storage)        bootstrap.sh
        │                            (provisions creds)
        ▼
Iceberg table files (parquet + metadata)
```

---

## 1. Docker Image Versions

| Component | Image | Purpose |
|---|---|---|
| Spark | `apache/spark:4.1.2` (custom build) | Compute engine |
| Polaris | `apache/polaris:latest` | Iceberg REST catalog |
| Polaris Admin Tool | `apache/polaris-admin-tool:latest` | Bootstrap realm |
| MinIO | `minio/minio:latest` | S3-compatible storage |
| Kafka | `confluentinc/cp-kafka:latest` | Streaming source |
| Postgres | `postgres:16-alpine` | Polaris persistent backend |

---

## 2. Spark Custom Dockerfile

Based on `apache/spark:4.1.2` with additional packages:

```dockerfile
FROM apache/spark:4.1.2
USER root
RUN apt-get update && apt-get install -y python3-pip curl procps
RUN python3 -m pip install boto3 tenacity python-dotenv
RUN mkdir -p /opt/spark/.ivy2 && chown -R spark:spark /opt/spark/.ivy2
COPY conf/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
WORKDIR /workspace/cnc
USER spark
```

### Known issues:
- **pip slow in Docker build** — Docker bridge network causes different CDN routing. Using `piwheels.org` mirror helps on ARM. On x86, use `pypi.org/simple` with increased timeout.
- **spark user has no real home** — Create `/opt/spark/.ivy2` as root, chown to spark, and set `spark.jars.ivy /opt/spark/.ivy2`.

---

## 3. spark-defaults.conf

### Catalog configuration (Polaris via OAuth2)
```properties
spark.sql.catalog.lakehouse             org.apache.polaris.spark.SparkCatalog
spark.sql.catalog.lakehouse.uri         http://polaris:8181/api/catalog
spark.sql.catalog.lakehouse.warehouse   warehouse
spark.sql.catalog.lakehouse.scope       PRINCIPAL_ROLE:ALL
spark.sql.catalog.lakehouse.io-impl     org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lakehouse.credential  <clientId>:<clientSecret>
spark.sql.catalog.lakehouse.oauth2-server-uri http://polaris:8181/api/catalog/v1/oauth/tokens
```

### S3FileIO (AWS SDK, for Iceberg table I/O)
```properties
spark.sql.catalog.lakehouse.s3.endpoint           http://minio:9000
spark.sql.catalog.lakehouse.s3.access-key-id      awsAccessKey
spark.sql.catalog.lakehouse.s3.secret-access-key  awsSecretKey
spark.sql.catalog.lakehouse.s3.path-style-access  true
spark.sql.catalog.lakehouse.client.region         us-east-1
```

### Hadoop S3A (currently commented out — not needed if S3FileIO is sufficient)
S3FileIO and fs.s3a have separate credential paths:
| Layer | Config prefix | Used by |
|---|---|---|
| Iceberg S3FileIO | `spark.sql.catalog.<name>.s3.*` | Iceberg table reads/writes |
| Hadoop S3A | `spark.hadoop.fs.s3a.*` | Spark I/O (checkpoints, etc.) |

Hadoop S3A may be needed for streaming checkpoint paths (e.g., `s3a://cnc-raw/checkpoints/*`), so uncomment if streaming fails.

### JARs (Maven packages)
```properties
spark.jars.packages  org.apache.polaris:polaris-spark-3.5_2.13:1.5.0,\
                     org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,\
                     org.apache.iceberg:iceberg-aws-bundle:1.11.0,\
                     org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2
spark.jars.ivy       /opt/spark/.ivy2
```

### Key lessons
- **oauth2-server-uri property** — Must use hyphen not dot: `oauth2-server-uri`, NOT `oauth2.server-uri`
- **scope** — `PRINCIPAL_ROLE:ALL` tells Polaris to activate all roles for this principal; it does NOT grant privileges by itself
- **No duplicate keys in spark-defaults.conf** — Last value wins, causes unpredictable behavior
- **authentication.type=none** — Polaris rejects with 401/empty body → `MismatchedInputException`. Use `credential` instead to trigger OAuth2 flow
- **Mount conf as volume** — In Terraform, `spark-defaults.conf` is mounted as a host volume, so changes take effect on container restart without rebuild

---

## 4. Polaris Setup

### Persistent backend (Postgres, NOT in-memory)
Polaris is configured with Postgres backend, so state survives restarts:
```yaml
polaris.persistence.type=relational-jdbc
quarkus.datasource.username=postgres
quarkus.datasource.password=postgres123
quarkus.datasource.jdbc.url=jdbc:postgresql://catalog-db:5432/polaris
```

### Bootstrap process
The Polaris admin tool container (`catalog-bootstrap`) runs once to create the realm:
```bash
bootstrap -r POLARIS -c POLARIS,polaris,polaris123
```

### Catalog creation (via bootstrap.sh)
```json
{
  "catalog": {
    "name": "warehouse",
    "type": "INTERNAL",
    "properties": { "default-base-location": "s3://warehouse" },
    "storageConfigInfo": {
      "storageType": "S3",
      "allowedLocations": ["s3://warehouse", "s3://warehouse/*"],
      "region": "us-east-1",
      "endpoint": "http://minio:9000",
      "pathStyleAccess": true,
      "stsUnavailable": true
    }
  }
}
```

Common mistakes that cause 400:
- Flat payload without `"catalog"` wrapper
- Lowercase `"type": "internal"` instead of `"INTERNAL"`
- `allowedLocations` without `/*` wildcard (blocks subdirectory writes)

### Role chain (all steps required)
```
principal (spark-user)
    └── principal-role (spark-role)
            └── catalog-role (warehouse-role) on catalog (warehouse)
                    └── grant: CATALOG_MANAGE_CONTENT
```

The `bootstrap.py` script automates the entire chain:
1. Get admin token (using `polaris:polaris123`)
2. Delete + recreate `spark-user` principal (guarantees fresh credentials)
3. Extract `credentials.clientId`/`clientSecret` from POST /principals response
4. Create `warehouse` catalog (idempotent)
5. Create `spark-role` principal role + assign to `spark-user`
6. Create `warehouse-role` catalog role + assign to `spark-role`
7. Grant `CATALOG_MANAGE_CONTENT` privilege
8. Get spark-user token → rotate credentials → write activated credential to `spark-defaults.conf`
9. `docker cp` the updated conf to spark-master and spark-worker containers

Note: Credential rotation is required. POST /principals returns unactivated credentials (token requests rejected). POST /principals/{name}/rotate (called AS the principal) issues the final activated credentials.

---

## 5. Full Stack — Terraform (primary deployment method)

```bash
# 1. Init and apply
cd infra/terraform
terraform init
terraform apply -auto-approve
```

### Force re-run after code changes
```bash
# After modifying bootstrap.py or spark-defaults.conf:
terraform taint null_resource.polaris_bootstrap null_resource.spark_init
terraform apply
```

### Verify
```bash
docker exec -it spark-master /opt/spark/bin/pyspark
```
```python
spark.sql("SHOW NAMESPACES IN lakehouse").show()
spark.sql("SELECT * FROM lakehouse.bronze.machine_telemetry_raw").show()
```

## 6. Full Stack — Docker Compose (alternative)

```bash
docker compose up --build -d
# Provision Polaris
python3 bootstrap.py
```

---

## 7. MinIO Buckets

| Bucket | Purpose |
|---|---|
| `warehouse` | Iceberg table storage (Polaris default base location) |
| `cnc-raw` | Streaming checkpoint directory |

Created via `mc`:
```bash
docker exec minio mc alias set local http://localhost:9000 minio minio123
docker exec minio mc mb local/warehouse --ignore-existing
docker exec minio mc mb local/cnc-raw --ignore-existing
```

---

## 8. Pipeline Namespaces

| Namespace | Layer | Tables |
|---|---|---|
| `lakehouse.bronze` | Raw ingestion | `machine_telemetry_raw`, `machine_failures_raw`, `maintenance_alerts_raw`, `quality_inspections_raw`, `production_orders_raw`, `operational_alerts_raw` |
| `lakehouse.silver` | Cleaned/transformed | `machine_telemetry`, `machine_failures`, `maintenance_alerts`, `quality_inspections`, `production_orders`, `operational_alerts`, `bronze_watermarks`, `maintenance_dim` |
| `lakehouse.gold` | Aggregated/analytics | `machine_efficiency_daily`, `downtime_summary`, `energy_consumption`, `predictive_maintenance_features`, `quality_defect_summary`, `operator_performance` |

---

## 9. For a Real Platform (MVP path)

Don't put credentials in `spark-defaults.conf` for a multi-user platform. Instead:

1. Your backend provisions a Polaris principal per user on login
2. Inject the credential into each user's Spark session dynamically:
```python
spark.conf.set("spark.sql.catalog.lakehouse.credential", f"{client_id}:{client_secret}")
```
3. When ready, replace internal Polaris auth with an external IdP (Keycloak, Auth0) — Polaris supports external OAuth2/JWKS validation natively
