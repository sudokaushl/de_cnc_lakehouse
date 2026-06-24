# MinIO Setup — Project Configuration

---

## Container
- Image: `minio/minio:latest`
- Ports: `9000` (S3 API), `9001` (Console)
- Command: `server /data --console-address ":9001"`

## Credentials
| Variable | Value |
|---|---|
| `MINIO_ROOT_USER` | `minio` |
| `MINIO_ROOT_PASSWORD` | `minio123` |
| AWS access key | `awsAccessKey` |
| AWS secret key | `awsSecretKey` |

These are set via Terraform variables in `terraform.tfvars`:
```hcl
minio_root_user     = "minio"
minio_root_password = "minio123"
aws_access_key      = "awsAccessKey"
aws_secret_key      = "awsSecretKey"
```

The AWS access/secret keys are used by Spark and Polaris for S3FileIO operations.

## Buckets
| Bucket | Purpose |
|---|---|
| `warehouse` | Iceberg table data (default base location for Polaris catalog) |
| `cnc-raw` | Kafka→Bronze streaming checkpoints |

Created via Terraform provisioner:
```bash
docker exec minio mc alias set local http://localhost:9000 "$MINIO_USER" "$MINIO_PASSWORD"
docker exec minio mc mb local/warehouse --ignore-existing
docker exec minio mc mb local/cnc-raw --ignore-existing
```

## Spark S3 Access — Root Credentials (Local Dev)

For local development, Spark uses MinIO root credentials directly in `spark-defaults.conf`:

```properties
spark.sql.catalog.lakehouse.s3.access-key-id            minio
spark.sql.catalog.lakehouse.s3.secret-access-key        minio123
spark.hadoop.fs.s3a.access.key                          minio
spark.hadoop.fs.s3a.secret.key                          minio123
```

This avoids the need to create a separate MinIO service account. For production, create a service account with scoped permissions.

## Creating a Service Account (if needed)
```bash
# Create policy file
cat > /tmp/minio-bucket-policy.json << 'EOF'
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": [
      "s3:GetObject", "s3:PutObject", "s3:DeleteObject",
      "s3:ListBucket", "s3:GetBucketLocation",
      "s3:ListBucketMultipartUploads", "s3:ListMultipartUploadParts",
      "s3:AbortMultipartUpload"
    ],
    "Resource": ["arn:aws:s3:::*"]
  }
}
EOF

# Create access key using MinIO root or existing user
docker exec minio mc admin accesskey create local \
  --access-key "myAccessKey" \
  --secret-key "mySecretKey" \
  --policy /tmp/minio-bucket-policy.json
```
