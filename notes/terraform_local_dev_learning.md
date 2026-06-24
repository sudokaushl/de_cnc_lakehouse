# Terraform for Local Docker Deployments — Learnings & Debugging

## Architecture: Terraform + Docker Provider

Instead of `docker compose`, use `kreuzwerker/docker` provider to manage each container,
network, volume, and image as individual Terraform resources. This gives full lifecycle
management (create, update, destroy) and state tracking.

---

## 1. Provider Setup

```hcl
terraform {
  required_providers {
    docker = {
      source  = "kreuzwerker/docker"
      version = "~> 3.0"
    }
    null = {
      source  = "hashicorp/null"
      version = "~> 3.0"
    }
  }
}

provider "docker" {
  host = var.docker_host  # default: "unix:///var/run/docker.sock"
}
```

### Provider selection rules
| Provider | Resource | Use case |
|---|---|---|
| `kreuzwerker/docker` | `docker_container`, `docker_network`, `docker_volume`, `docker_image` | Core infra |
| `hashicorp/null` | `null_resource` | local-exec provisioners for health checks, topic/bucket creation |

**Note:** The `minio/minio` and `mongey/kafka` providers were considered but dropped due to
timing issues. All provisioning is done via `null_resource` + `docker exec`.

### Docker images as Terraform resources
Images are managed via `docker_image` resources in `images.tf`:

```hcl
# Images pulled from Docker Hub
resource "docker_image" "kafka"       { name = "confluentinc/cp-kafka:latest" }
resource "docker_image" "minio"       { name = "minio/minio:latest" }
resource "docker_image" "polaris"     { name = "apache/polaris:latest" }
resource "docker_image" "polaris_admin_tool" { name = "apache/polaris-admin-tool:latest" }
resource "docker_image" "postgres"    { name = "postgres:16-alpine" }

# Spark is built locally from Dockerfile
resource "docker_image" "spark" {
  name       = "spark-custom:latest"
  build {
    context    = local.project_root
    dockerfile = "infra/docker/spark/Dockerfile"
    tag        = ["spark-custom:latest"]
  }
}
```

---

## 2. Secrets & Variable Management

### Terraform variables file
```hcl
# terraform.tfvars (gitignored)
minio_root_user         = "minio"
minio_root_password     = "minio123"
polaris_admin_user      = "polaris"
polaris_admin_password  = "polaris123"
postgres_user           = "postgres"
postgres_password       = "postgres123"
aws_access_key          = "awsAccessKey"
aws_secret_key          = "awsSecretKey"
```

### Important: Function calls NOT allowed in variable default
```hcl
# ❌ ERROR: Functions may not be called here
variable "project_root" {
  default = abspath("${path.module}/../..")
}

# ✅ Fix: use locals instead
locals {
  project_root = var.project_root != null ? var.project_root : abspath("${path.module}/../..")
}
```

### Dynamic volumes (conditional)
```hcl
locals {
  minio_volumes = var.minio_data_host_path != null ? [
    {
      host_path      = var.minio_data_host_path
      container_path = "/data"
    }
  ] : []
}
# Used with dynamic block:
dynamic "volumes" {
  for_each = local.minio_volumes
  content {
    host_path      = volumes.value.host_path
    container_path = volumes.value.container_path
  }
}
```

---

## 3. Docker Container Dependencies

### depends_on vs health checks

`depends_on` in Terraform only waits for the **resource to be created**, NOT for the
container to be healthy or the application inside to be ready.

All containers have healthchecks defined:
```hcl
resource "docker_container" "minio" {
  healthcheck {
    test         = ["CMD", "curl", "-f", "http://localhost:9000/minio/health/live"]
    interval     = "10s"
    timeout      = "30s"
    retries      = 5
    start_period = "30s"
  }
}
```

### Container DNS: network aliases
In Docker Compose, the **service name** is the DNS name. In the Docker provider,
the **container name** is the DNS name. Add aliases if other containers expect a
different hostname:

```hcl
resource "docker_container" "catalog_db" {
  name = "polaris-db"                     # DNS: polaris-db
  networks_advanced {
    name    = docker_network.lakehouse.name
    aliases = ["catalog-db"]              # Extra DNS: catalog-db
  }
}
```

**Common error:** `UnknownHostException: catalog-db` — fix with `aliases`.

---

## 4. Health Check Waiters (null_resource + local-exec)

Since `depends_on` doesn't wait for container health, use a waiter:

```hcl
resource "null_resource" "wait_for_kafka" {
  triggers = {
    container_id = docker_container.kafka.id
  }
  provisioner "local-exec" {
    command = <<EOF
      echo "Waiting for Kafka broker to be ready..."
      for i in $(seq 1 60); do
        docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 >/dev/null 2>&1 && break
        sleep 3
      done
      docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
    EOF
  }
  depends_on = [docker_container.kafka]
}
```

### Health check strategies by service type
| Service | Check method | Command |
|---|---|---|
| MinIO | HTTP health endpoint | `curl -sf http://localhost:9000/minio/health/live` |
| Kafka | docker exec kafka-topics | `docker exec kafka kafka-topics --list --bootstrap-server localhost:9092` |
| Postgres | pg_isready | `docker exec polaris-db pg_isready -U postgres` |
| Polaris | Docker health status | `docker inspect --format='{{.State.Health.Status}}' polaris` |

### Pitfall: TCP port check is NOT enough for Kafka
```bash
# ❌ Port open ≠ broker ready
(echo > /dev/tcp/localhost/9092) 2>/dev/null

# ✅ Use kafka-topics instead
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 5. Provisioning After Containers Start

### Kafka topics
```hcl
resource "null_resource" "kafka_topics" {
  triggers = { kafka_id = docker_container.kafka.id }
  provisioner "local-exec" {
    command = <<EOF
      for topic in cnc.telemetry cnc.failures cnc.maintenance cnc.quality cnc.orders cnc.alerts; do
        docker exec kafka kafka-topics --create \
          --topic "$topic" \
          --bootstrap-server localhost:9092 \
          --partitions 3 \
          --replication-factor 1 \
          --if-not-exists
      done
    EOF
  }
  depends_on = [null_resource.wait_for_kafka]
}
```

### MinIO buckets (via mc)
```hcl
resource "null_resource" "minio_buckets" {
  triggers = { minio_id = docker_container.minio.id }
  provisioner "local-exec" {
    command = <<EOF
      docker exec minio mc alias set local http://localhost:9000 "$MINIO_USER" "$MINIO_PASSWORD"
      for bucket in warehouse cnc-raw; do
        docker exec minio mc mb "local/$bucket" --ignore-existing
      done
    EOF
    environment = {
      MINIO_USER     = var.minio_root_user
      MINIO_PASSWORD = var.minio_root_password
    }
  }
  depends_on = [null_resource.wait_for_minio]
}
```

### Polaris bootstrap (Python)
```hcl
resource "null_resource" "polaris_bootstrap" {
  triggers = {
    script_hash = filesha256("${local.project_root}/bootstrap.py")
    realm       = var.polaris_realm
  }
  provisioner "local-exec" {
    working_dir = local.project_root
    command     = "python3 bootstrap.py"
  }
  depends_on = [null_resource.wait_for_polaris]
}
```

### Spark table initialization
```hcl
resource "null_resource" "spark_init" {
  triggers = {
    spark_id           = docker_container.spark_master.id
    bootstrap_hash     = filesha256("${local.project_root}/bootstrap.py")
  }
  provisioner "local-exec" {
    working_dir = local.project_root  # required for relative paths (pipeline/, conf/)
    command = <<EOF
      docker cp conf/spark/spark-defaults.conf spark-master:/opt/spark/conf/spark-defaults.conf
      docker cp conf/spark/spark-defaults.conf spark-worker:/opt/spark/conf/spark-defaults.conf
      docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit /workspace/cnc/pipeline/init/create_tables.py
    EOF
  }
  depends_on = [
    docker_container.spark_master,
    null_resource.polaris_bootstrap,
    null_resource.kafka_topics,
    null_resource.minio_buckets,
  ]
}
```

---

## 6. macOS Docker Desktop Pitfalls

### File bind mounts: inode tracking
Docker for macOS uses gRPC FUSE (virtiofs) for file sharing. When a file is **replaced** (new inode), Docker loses track of it — `ls` shows the file but `cat` / reads return "No such file or directory".

**Problem commands** (create new inode):
- `sed -i` on macOS — writes to a temp file, renames over original
- Any atomic write that creates a new file and swaps it in

**Safe commands** (preserve inode):
- `open(file, 'w')` in Python — truncates existing file in place
- `dd` / direct writes to same fd

**Workaround:** Use `docker cp` to push files into containers instead of relying on bind mounts for live updates. Volume mounts for directories (not files) are more reliable.

### gRPC FUSE `/host_mnt` prefix
Directory bind mounts on macOS may get a `/host_mnt/` prefix inside Docker, making the mount unreachable. The container sees the directory tree but reads fail.
- **Symptom:** `ls /workspace/cnc/` shows files, but reading any file returns "No such file or directory"
- **Fix (when mount is broken):** Use `docker cp` to copy code into a container-native path (`/tmp/cnc/`)
- **Fix (permanent):** Recreate the container (`terraform taint + apply`) — Docker Desktop may recover the mount on a fresh container
- **Current state:** The mount works after container recreation, so the pipeline code is used directly from `/workspace/cnc/pipeline` without needing `/tmp` copies

### `docker cp` trailing slash behavior
| Syntax | Behavior |
|---|---|
| `docker cp src/ container:/dest/` | Copies **contents** of `src/` into **existing** `/dest/` dir |
| `docker cp src container:/dest/` | Copies `src` **directory itself** into `/dest/` (result: `/dest/src/`) |

With trailing slash on source, the destination dir must already exist. `docker cp` may fail silently when the destination was recently deleted. **Safer:** omit trailing slash and copy the whole directory.

---

## 7. Terraform local-exec Heredoc Pitfall

### `\` line continuation does NOT work in local-exec
Terraform's `local-exec` runs commands via `sh -c "..."`. Inside double quotes, `\` followed by a newline is NOT a line continuation — it's a literal backslash + newline.

```hcl
# ❌ BROKEN: \ + newline passed as literal argument to spark-submit
command = <<EOF
  docker exec spark-master spark-submit \
    /path/to/script.py
EOF
```

Spark receives `/path/to/script.py` as a second argument. The first argument is `/workspace/cnc/\` (with newline), which Spark tries to treat as a JAR file → `Failed to get main class in JAR`.

```hcl
# ✅ FIX: All on one line, no continuation
command = <<EOF
  docker exec spark-master spark-submit /path/to/script.py
EOF
```

### `working_dir` is required for relative paths
Provisioners inherit CWD from where terraform runs (e.g., `infra/terraform/`). If the command uses relative paths, always set `working_dir`:

```hcl
provisioner "local-exec" {
  working_dir = local.project_root
  command     = "docker cp pipeline/ container:/tmp/"  # pipeline/ resolved from project root
}
```

### null_resource trigger cascade
`null_resource` provisioners only run when triggers change. Changing the command text does NOT re-run it — you must change a trigger value or use `terraform taint`.

```hcl
triggers = {
  container_id = docker_container.app.id
  config_hash  = filesha256("${path.module}/config.sh")  # add this to cascade
}
```

---

## 8. Polaris Credentials

Polaris has **two** credential concepts:

| Credential | Format | Used for |
|---|---|---|
| Login (root) | `principalName:password` | Getting OAuth token from `/oauth/tokens` |
| Client credential | `clientId:clientSecret` | `spark.sql.catalog.lakehouse.credential` |

```properties
# spark-defaults.conf
spark.sql.catalog.lakehouse.credential    <clientId>:<clientSecret>
```

In the current project, the bootstrap script uses the `polaris` admin password directly
for token auth. A separate `spark-user` principal is created with its own credential.

---

## 9. Bootstrap: Bash → Python Migration

The original `bootstrap.sh` was converted to `bootstrap.py` due to cumulative issues:

| Issue | bash | Python |
|---|---|---|
| Credential extraction | Fragile pipe to python3 | Direct `json.loads()` |
| File inode preservation | `sed -i` creates new inode (breaks Docker bind mount on macOS) | `open(file, 'w')` preserves inode |
| Docker cp | External command call | Native `subprocess.run()` |
| Error handling | `set -euo pipefail` with tricky idempotent `|| true` | Structured try/except |
| Debugging | Hidden stderr via `2>/dev/null` | Explicit debug prints to stderr |

### bootstrap.py Flow
1. Get admin token → create/delete-recreate `spark-user` principal → extract `credentials.clientId`/`clientSecret`
2. Create warehouse catalog (idempotent)
3. Create principal role `spark-role` + assign to `spark-user`
4. Create catalog role `warehouse-role` + assign to `spark-role`
5. Grant `CATALOG_MANAGE_CONTENT`
6. Get spark-user token using initial credential → rotate to get activated credential
7. Write rotated credential to `spark-defaults.conf` + `docker cp` to running containers

**Key lesson:** Polaris `POST /principals` returns credentials at top-level `credentials.clientId`/`clientSecret` (NOT `principalCredentials` or nested inside `principal`).

---

## 10. Data Simulator

The data simulator container generates fake CNC machine events and publishes them to Kafka topics for the lakehouse pipeline to consume.

```hcl
resource "docker_container" "simulator" {
  name  = "data-simulator"
  image = docker_image.python.image_id

  command = [
    "sh", "-c",
    "pip install -q kafka-python faker python-dotenv tenacity && while true; do python3 /workspace/cnc/services/simulator/test.py; sleep 5; done"
  ]

  env = [
    "KAFKA_BROKER=kafka:9092",
    "KAFKA_TOPIC_TELEMETRY=cnc.telemetry",
    "KAFKA_TOPIC_FAILURES=cnc.failures",
    "KAFKA_TOPIC_MAINTENANCE=cnc.maintenance",
    "KAFKA_TOPIC_QUALITY=cnc.quality",
    "KAFKA_TOPIC_ORDERS=cnc.orders",
    "KAFKA_TOPIC_ALERTS=cnc.alerts",
    "SIMULATOR_EVENT_RATE_PER_SECOND=15",
    "SIMULATOR_FAILURE_PROBABILITY=0.02",
    "SIMULATOR_QUALITY_PROBABILITY=0.20",
    "SIMULATOR_ORDER_PROBABILITY=0.12",
    "SIMULATOR_MAINTENANCE_PROBABILITY=0.04",
  ]

  volumes {
    host_path      = local.project_root
    container_path = "/workspace/cnc"
  }

  networks_advanced {
    name = docker_network.lakehouse.name
  }

  depends_on = [docker_container.kafka]
}
```

### Details
- Uses `python:3.12-slim` image (no custom Dockerfile needed)
- Installs dependencies (`kafka-python`, `faker`, `tenacity`, `python-dotenv`) on startup
- Runs `test.py` in an infinite `while true` loop with 5s sleep between batches
- Generates 6 event types matching the 6 Kafka topics (telemetry, failures, maintenance, quality, orders, alerts)
- Event probabilities and rates configurable via environment variables
- Depends only on Kafka (starts after Kafka is healthy)

### Topics produced
| Topic | Event type | Default probability |
|---|---|---|
| `cnc.telemetry` | Sensor readings (temp, vibration, rpm, power, etc.) | 100% (every cycle) |
| `cnc.failures` | Machine failure events | 2% |
| `cnc.maintenance` | Maintenance alerts | 4% |
| `cnc.quality` | Quality inspection results | 20% |
| `cnc.orders` | Production orders | 12% |
| `cnc.alerts` | Anomaly detection alerts | 1% |

---

## 11. Pipeline Jobs

The data pipeline has 4 Spark jobs that transform data through bronze → silver → gold layers.

### 11.1 `01_kafka_to_bronze.py` — Streaming Ingest

Runs continuously via Spark Structured Streaming, consuming from all 6 Kafka topics and writing to Iceberg bronze tables.

```bash
docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit \
  /workspace/cnc/pipeline/jobs/01_kafka_to_bronze.py
```

**Key details:**
- Uses `readStream` with Kafka source, writes via `toTable()` (returns `StreamingQuery`, no `.start()`)
- Checkpoints at `/workspace/cnc/logs/checkpoints/kafka-to-bronze/` (local path, not `s3a://`)
- Bronze tables partitioned by `ingest_date` (DATE column, avoids unsupported Iceberg `days()` transform)
- `from_json` in Spark always produces nullable fields — bronze table DDLs must omit `NOT NULL`
- `failOnDataLoss=false` prevents crash on Kafka retention expiry

### 11.2 `02_bronze_to_silver.py` — Batch Deduplication

Reads bronze tables, deduplicates via `ROW_NUMBER() OVER(PARTITION BY ...)`, inserts into silver tables, and tracks progress via a watermark table (`lakehouse.silver.bronze_watermarks`).

```bash
docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit \
  /workspace/cnc/pipeline/jobs/02_bronze_to_silver.py
```

**Key details:**
- Uses a common `dedup_insert` helper with watermark tracking (function parameter is `dedupe_key`, not `dedup_key`)
- Handles empty `extra_filter` with conditional `AND` clause (`extra_clause`)
- Each loader matches source/target table names correctly (e.g., `{BRONZE}.{BRONZE.TABLES.failures}` not `.failure`)

### 11.3 `03_maintenance_merge.py` — Maintenance Dimension Merge

Merges maintenance alerts into a dimension table (`lakehouse.silver.maintenance_dim`) using `MERGE INTO`.

```bash
docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit \
  /workspace/cnc/pipeline/jobs/03_maintenance_merge.py
```

### 11.4 `04_silver_to_gold.py` — Gold Aggregations

Reads from silver tables, computes aggregates, and merges into gold mart tables.

```bash
docker exec -e PYTHONPATH=/workspace/cnc/pipeline spark-master /opt/spark/bin/spark-submit \
  /workspace/cnc/pipeline/jobs/04_silver_to_gold.py
```

**Gold tables produced:**

| Table | Source | Aggregation |
|---|---|---|
| `machine_efficiency_daily` | Telemetry | Avg power, spindle load, tool wear, runtime/downtime ratio by machine/day/shift |
| `downtime_summary` | Telemetry | Downtime minutes, alarm/maintenance intervals by machine/day |
| `energy_consumption` | Telemetry | Estimated kWh, peak power by machine/day/shift |
| `predictive_maintenance_features` | Telemetry + Failures + Alerts | Temperature, vibration, tool wear stats with failure/maintenance event counts |
| `quality_defect_summary` | Quality inspections | Avg defect rate, pass/fail counts by machine/camera station/day |
| `operator_performance` | Production orders | Orders processed, completed units, scrap rate, cycle time by operator/shift/day |

**Key fixes applied:**
- Silver tables lack `event_date` column (only `event_ts`). Gold queries use `date(event_ts)` in WHERE and GROUP BY
- `COALESCE` requires wrapping in aggregate (`MAX(COALESCE(...))`) when used with GROUP BY
- Source table for `predictive_maintenance_features` is telemetry, not failures (needs temperature/vibration fields)

### 11.5 Layer Structure

```
bronze (raw, partitioned by ingest_date)
├── machine_telemetry_raw
├── machine_failures_raw
├── maintenance_alerts_raw
├── quality_inspections_raw
├── production_orders_raw
└── operational_alerts_raw

silver (deduplicated, cleansed)
├── machine_telemetry       (+ event_ts, event_date, shift, raw_payload)
├── machine_failures        (+ event_ts)
├── maintenance_alerts      (+ event_ts)
├── quality_inspections     (+ event_ts)
├── production_orders       (+ event_ts)
├── operational_alerts      (+ event_ts)
├── maintenance_dim         (merge target for 03_maintenance_merge)
└── bronze_watermarks       (watermark tracking)

gold (aggregated marts)
├── machine_efficiency_daily
├── downtime_summary
├── energy_consumption
├── predictive_maintenance_features
├── quality_defect_summary
└── operator_performance
```
---

## 12. Terraform State Management

### Common commands
| Command | Use case |
|---|---|
| `terraform state list` | List all tracked resources |
| `terraform state rm <resource>` | Remove a resource from state (keep actual infra) |
| `terraform import <resource> <id>` | Add existing infra to state |
| `terraform plan` | Preview changes |
| `terraform apply -auto-approve` | Apply without confirmation prompt |
| `terraform destroy -target=<resource>` | Destroy specific resource |

### Recovery from partial failures
- **Most cases:** Fix the issue and run `terraform apply` again
- **Exception:** `null_resource` with `local-exec` becomes **tainted** on failure
- **If state gets corrupted:** `terraform destroy` then `terraform apply`

### When to clean provider cache
```bash
rm -rf .terraform .terraform.lock.hcl
terraform init -reconfigure
```

**Error symptom:** `The argument "minio_server" is required` even after removing the MinIO provider.

### Replace specific containers
```bash
terraform apply -replace=docker_container.spark_master -replace=docker_container.spark_worker
terraform destroy -target=docker_container.spark_master -target=docker_container.spark_worker
```

---

## 13. Common Errors and Fixes

| Error | Root cause | Fix |
|---|---|---|
| `container name is already in use` | Orphaned container | `docker rm -f <name>` |
| `Function calls not allowed` | Using function in variable `default` | Move to `locals` block |
| `File file:/workspace/cnc/\n does not exist` | `\` line continuation in terraform heredoc | Remove all `\` continuations, use one-line commands |
| `cat: file: No such file or directory` (ls shows it) | macOS Docker bind mount stale inode | Use `docker cp` instead of bind mount for file updates |
| `Failed to get main class in JAR` | Spark receives truncated path as first argument | Don't use `\` continuation in `local-exec` heredocs |
| `python3: can't open file: No such file or directory` | `docker cp pipeline/` failed silently | Use `docker cp pipeline` (no trailing slash) |
| `The Access Key Id provided does not exist` | MinIO service account never created | Use MinIO root credentials in spark-defaults.conf |
| `unauthorized_client` (401) | Polaris principal doesn't exist or credential expired | bootstrap.py now creates + rotates spark-user principal |
| `unauthorized_client: The client is not authorized` | Stale credential in spark-defaults.conf | bootstrap.py writes rotated credential to conf + `docker cp` to containers |
| `ModuleNotFoundError: No module named 'common'` | PYTHONPATH not set | `docker exec -e PYTHONPATH=/tmp/cnc/pipeline` |
| `UnknownHostException: catalog-db` | Container DNS name mismatch | Add `aliases = ["catalog-db"]` |
| `client has run out of available brokers` | Kafka not ready when provider connects | Use `null_resource` + `docker exec` |
| `Connection refused` on MinIO port | Provider connects before container ready | Use `null_resource` waiter |
| `network with name lakehouse already exists` | Network exists but not in state | `terraform import docker_network.lakehouse lakehouse` |
| `null_resource` provisioner doesn't re-run after code change | Triggers unchanged | `terraform taint null_resource.xyz` or add `filesha256()` to triggers |
| `CANNOT_LOAD_CHECKPOINT_FILE_MANAGER` | Streaming checkpoint uses `s3a://` but hadoop-aws JAR missing | Change checkpoint to local path on bind mount (`/workspace/cnc/logs/checkpoints/...`) |
| `AttributeError: 'StreamingQuery' object has no attribute 'start'` | `toTable()` already starts the query; calling `.start()` is wrong | Remove `.start()` after `.toTable()` |
| `days(ingest_ts) is not currently supported` | Iceberg `days()`/`day()` transform not supported by Spark 4.1 + Iceberg 1.11.0 combo | Use a DATE column partitioned by value (e.g., `ingest_date DATE`, `PARTITIONED BY (ingest_date)`) |
| `Field source_topic not found in source schema` | Streaming produces `source_topic` but table DDL doesn't include it | Add `source_topic STRING` to table DDL |
| `Cannot write incompatible dataset to table` | `from_json` produces nullable fields but table has `NOT NULL` constraints | Strip `NOT NULL` from table DDL via `.replace(' NOT NULL', '')` |
| `Cannot invoke ... because the return value of scala.Option.get() is null` | Spark 4.1.2 bug in Kafka progress reporter | Add `.option("failOnDataLoss", "false")` |
| `dedup_insert() got an unexpected keyword argument 'partition_spec'` | Function signature doesn't accept `partition_spec` (dead code removed) | Remove `partition_spec=` from all callers |
| `type object 'TABLES' has no attribute 'failure'` | Config attribute is `failures` (plural) but code uses `.failure` | Fix to `BRONZE.TABLES.failures` |
| `[PARSE_SYNTAX_ERROR] extra input 'AND'` | Empty `extra_filter` produces `AND ` at end of WHERE | Use conditional `extra_clause` — only add `AND` when non-empty |
| `[UNRESOLVED_COLUMN] event_date cannot be resolved` | Silver tables have `event_ts` but not `event_date` | Use `date(event_ts)` in gold queries instead of `event_date` |
| `[MISSING_AGGREGATION] non-aggregating expression` | `COALESCE(...)` not in GROUP BY | Wrap in `MAX(COALESCE(...))` |

---

## 14. Full Apply Dependency Chain

```
docker_network.lakehouse
  ├── docker_container.minio
  │     └── null_resource.wait_for_minio
  │           └── null_resource.minio_buckets  (buckets + Spark code copy)
  │                 └── null_resource.spark_init
  ├── docker_container.kafka
  │     └── null_resource.wait_for_kafka
  │           └── null_resource.kafka_topics
  │                 └── null_resource.spark_init
  ├── docker_container.catalog_db (postgres)
  ├── docker_container.catalog_bootstrap  (one-shot realm init)
  ├── docker_container.catalog (polaris)
  │     └── null_resource.wait_for_polaris
  │           └── null_resource.polaris_bootstrap
  │                 │  └── python3 bootstrap.py
  │                 │      1. Create spark-user principal
  │                 │      2. Create catalog + roles + grants
  │                 │      3. Rotate credentials
  │                 │      4. Write credential to spark-defaults.conf
  │                 │      5. docker cp conf to spark-master & spark-worker
  │                 └── null_resource.spark_init
  ├── docker_container.kafka
  │     └── docker_container.simulator (depends on kafka)
  │           └── Installs deps + loops test.py → produces 6 event types
  └── docker_container.spark_master (depends on minio, catalog, kafka)
        └── docker_container.spark_worker (depends on spark_master)
              └── null_resource.spark_init
                    │  1. docker cp spark-defaults.conf to containers
                    │  2. spark-submit /workspace/cnc/pipeline/init/create_tables.py
                    └── Creates namespaces + bronze/silver/gold tables
                          (spark_init depends on polaris_bootstrap, kafka_topics, minio_buckets)

Pipeline execution (manual, after terraform apply):
  └── docker exec spark-submit jobs/01_kafka_to_bronze.py    (streaming, runs continuously)
  └── docker exec spark-submit jobs/02_bronze_to_silver.py   (batch dedup)
  └── docker exec spark-submit jobs/03_maintenance_merge.py  (merge dim table)
  └── docker exec spark-submit jobs/04_silver_to_gold.py     (gold aggregations)
```

## 15. MinIO Credentials for Spark

**Pitfall:** Iceberg's S3FileIO and Hadoop S3A need valid MinIO credentials. If the spark-defaults.conf uses `awsAccessKey`/`awsSecretKey` but no corresponding MinIO service account was created, S3 operations return `403 Forbidden: The Access Key Id you provided does not exist`.

**Fix (local dev):** Use MinIO root credentials directly in `spark-defaults.conf`:

```properties
spark.sql.catalog.lakehouse.s3.access-key-id            minio
spark.sql.catalog.lakehouse.s3.secret-access-key        minio123
spark.hadoop.fs.s3a.access.key                          minio
spark.hadoop.fs.s3a.secret.key                          minio123
```

For production, create a MinIO service account with scoped permissions and use those credentials instead.

---

## 16. Volumes

| Volume name | Mounts to | Used by |
|---|---|---|
| `kafka-data` | `/var/lib/kafka/data` | Kafka |
| `pg-data` | `/var/lib/postgresql/data` | Postgres (Polaris backend) |
| `polaris-data` | `/opt/polaris` | Polaris |
| `ivy2-cache` | `/opt/spark/.ivy2` | Spark (cached Maven JARs) |

Plus host bind mounts:
- `local.project_root:/workspace/cnc` — Spark master & worker (code access)
- `conf/spark/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf` — Spark config (⚠️ unreliable on macOS, use `docker cp` instead)

## 17. Spark Logs

All Spark log files (event logs, derby.log, temp files, streaming checkpoints) are redirected to `logs/` at the project root via `spark-defaults.conf`:

```properties
spark.eventLog.enabled              true
spark.eventLog.dir                  /workspace/cnc/logs/spark-events
spark.local.dir                     /workspace/cnc/logs/spark-temp
spark.sql.streaming.checkpointLocation  /workspace/cnc/logs/checkpoints
spark.driver.extraJavaOptions       -Dderby.stream.error.file=/workspace/cnc/logs/derby.log
```

Since `/workspace/cnc` is mounted from the host project root, these map to `./logs/` on the host. The `logs/.gitkeep` file ensures the directory is tracked in git while contents are gitignored.
