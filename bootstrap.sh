set -euo pipefail

echo "Starting bootstrap.sh: creating catalogs, principals, and roles"

POLARIS_URL="${POLARIS_URL:-http://localhost:8181}"
REALM="${REALM:-POLARIS}"
ADMIN_ID="${ADMIN_ID:-polaris}"
ADMIN_SECRET="${ADMIN_SECRET:-polaris123}"
SPARK_USER="${SPARK_USER:-spark-user}"

SPARK_CONF="${SPARK_CONF:-conf/spark/spark-defaults.conf}"

# Helper to run curl and report outcome
do_curl() {
  desc="$1"; shift
  resp=$(curl -s -w "\n%{http_code}" "$@")
  http_code=$(echo "$resp" | tail -n1)
  body=$(echo "$resp" | sed '$d')
  if [ "$http_code" -ge 200 ] && [ "$http_code" -lt 300 ]; then
    echo "$desc: success (HTTP $http_code)"
    return 0
  else
    echo "$desc: skipped (HTTP $http_code) - $body"
    return 1
  fi
}

# Get admin token
token_resp=$(curl -s -w "\n%{http_code}" -X POST "${POLARIS_URL}/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=${ADMIN_ID}&client_secret=${ADMIN_SECRET}&scope=PRINCIPAL_ROLE:ALL")
token_code=$(echo "$token_resp" | tail -n1)
token_body=$(echo "$token_resp" | sed '$d')
if [ "$token_code" -ge 200 ] && [ "$token_code" -lt 300 ]; then
  TOKEN=$(echo "$token_body" | python3 -c "import sys,json; print(json.load(sys.stdin).get('access_token',''))")
  if [ -z "$TOKEN" ]; then
    echo "Failed to parse access token from response: $token_body"
    exit 1
  fi
  echo "Obtained access token"
else
  echo "Token request failed (HTTP $token_code): $token_body"
  exit 1
fi

# --- Step 1: Delete and recreate spark-user to guarantee fresh credentials ---
do_curl "Delete principal ${SPARK_USER} (clean slate)" -X DELETE \
  "${POLARIS_URL}/api/management/v1/principals/${SPARK_USER}" \
  -H "Authorization: Bearer $TOKEN" -H "Polaris-Realm: ${REALM}" || true

echo ""
echo "Creating ${SPARK_USER} principal..."
create_resp=$(curl -s -X POST "${POLARIS_URL}/api/management/v1/principals" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Polaris-Realm: ${REALM}" \
  -d "{\"principal\":{\"name\":\"${SPARK_USER}\",\"type\":\"service\"}}")
echo "Create response: $create_resp" >&2
client_id=$(echo "$create_resp" | python3 -c "
import sys,json
d=json.load(sys.stdin)
print(d.get('credentials', {}).get('clientId', ''))
" 2>/dev/null)
client_secret=$(echo "$create_resp" | python3 -c "
import sys,json
d=json.load(sys.stdin)
print(d.get('credentials', {}).get('clientSecret', ''))
" 2>/dev/null)
if [ -z "$client_id" ] || [ -z "$client_secret" ]; then
  echo "FAILED: Could not extract credentials from create response"
  echo "Raw: $create_resp"
  exit 1
fi
create_code="${client_id}:${client_secret}"
echo "Extracted initial credential: ${client_id}:****"

# --- Step 2: Create warehouse catalog ---
do_curl "Create warehouse catalog" -X POST "${POLARIS_URL}/api/management/v1/catalogs" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Polaris-Realm: ${REALM}" \
  -d '{"catalog":{"name":"warehouse","type":"INTERNAL","properties":{"default-base-location":"s3://warehouse"},"storageConfigInfo":{"storageType":"S3","allowedLocations":["s3://warehouse","s3://warehouse/*"],"region":"us-east-1","endpoint":"http://minio:9000","pathStyleAccess":true,"stsUnavailable":true}}}' || true

# --- Step 3: Create principal role and assign ---
do_curl "Create principal role spark-role" -X POST "${POLARIS_URL}/api/management/v1/principal-roles" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -H "Polaris-Realm: ${REALM}" \
  -d '{"principalRole":{"name":"spark-role"}}' || true

do_curl "Assign spark-role to ${SPARK_USER}" -X PUT "${POLARIS_URL}/api/management/v1/principals/${SPARK_USER}/principal-roles" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -H "Polaris-Realm: ${REALM}" \
  -d '{"principalRole":{"name":"spark-role"}}' || true

# --- Step 4: Create catalog role and assign ---
do_curl "Create catalog role warehouse-role" -X POST "${POLARIS_URL}/api/management/v1/catalogs/warehouse/catalog-roles" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -H "Polaris-Realm: ${REALM}" \
  -d '{"catalogRole":{"name":"warehouse-role"}}' || true

do_curl "Assign warehouse-role to spark-role" -X PUT "${POLARIS_URL}/api/management/v1/principal-roles/spark-role/catalog-roles/warehouse" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -H "Polaris-Realm: ${REALM}" \
  -d '{"catalogRole":{"name":"warehouse-role"}}' || true

# --- Step 5: Grant full access ---
do_curl "Grant CATALOG_MANAGE_CONTENT" -X PUT "${POLARIS_URL}/api/management/v1/catalogs/warehouse/catalog-roles/warehouse-role/grants" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -H "Polaris-Realm: ${REALM}" \
  -d '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}' || true

# --- Step 6: Activate credentials via rotation ---
echo ""
echo "Activating credentials for ${SPARK_USER}..."

spark_token_resp=$(curl -s -w "\n%{http_code}" -X POST "${POLARIS_URL}/api/catalog/v1/oauth/tokens" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "grant_type=client_credentials&client_id=${client_id}&client_secret=${client_secret}&scope=PRINCIPAL_ROLE:ALL")
spark_token_code=$(echo "$spark_token_resp" | tail -n1)
spark_token_body=$(echo "$spark_token_resp" | sed '$d')
if [ "$spark_token_code" -ge 200 ] && [ "$spark_token_code" -lt 300 ]; then
  SPARK_TOKEN=$(echo "$spark_token_body" | python3 -c "import sys,json; print(json.load(sys.stdin).get('access_token',''))")
  echo "Obtained spark-user pre-rotation token"
else
  echo "Spark-user token request failed (HTTP $spark_token_code): $spark_token_body"
  exit 1
fi

rotate_resp=$(curl -s -X POST \
  "${POLARIS_URL}/api/management/v1/principals/${SPARK_USER}/rotate" \
  -H "Authorization: Bearer $SPARK_TOKEN" \
  -H "Polaris-Realm: ${REALM}")
rotate_client_id=$(echo "$rotate_resp" | python3 -c "
import sys,json
d=json.load(sys.stdin)
print(d.get('credentials', {}).get('clientId', ''))
" 2>/dev/null)
rotate_client_secret=$(echo "$rotate_resp" | python3 -c "
import sys,json
d=json.load(sys.stdin)
print(d.get('credentials', {}).get('clientSecret', ''))
" 2>/dev/null)
if [ -z "$rotate_client_id" ] || [ -z "$rotate_client_secret" ]; then
  echo "Failed to rotate credentials: $rotate_resp"
  exit 1
fi
rotate_code="${rotate_client_id}:${rotate_client_secret}"
echo "Activated credential: ${rotate_client_id}:****"

# --- Step 7: Update spark-defaults.conf (in-place, preserves inode for Docker bind mount) ---
if [ -f "$SPARK_CONF" ]; then
  python3 -c "
import re
with open('$SPARK_CONF', 'r') as f:
    content = f.read()
content = re.sub(
    r'^spark\.sql\.catalog\.lakehouse\.credential\s+.*',
    'spark.sql.catalog.lakehouse.credential                ${rotate_code}',
    content,
    flags=re.MULTILINE
)
with open('$SPARK_CONF', 'w') as f:
    f.write(content)
"
  echo "Updated $SPARK_CONF with new credential"
else
  echo "WARN: $SPARK_CONF not found, credential not persisted"
fi

echo ""
echo "Bootstrap complete. Credential written to ${SPARK_CONF}"
