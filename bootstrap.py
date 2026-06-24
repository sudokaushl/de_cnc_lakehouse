#!/usr/bin/env python3
"""Bootstrap Polaris: create catalog, principal, roles, rotate credentials, update spark-defaults.conf."""

import json
import os
import re
import sys
import urllib.request
import urllib.parse
import urllib.error


POLARIS_URL = os.environ.get("POLARIS_URL", "http://localhost:8181")
REALM = os.environ.get("REALM", "POLARIS")
ADMIN_ID = os.environ.get("ADMIN_ID", "polaris")
ADMIN_SECRET = os.environ.get("ADMIN_SECRET", "polaris123")
SPARK_USER = os.environ.get("SPARK_USER", "spark-user")
SPARK_CONF = os.environ.get("SPARK_CONF", "conf/spark/spark-defaults.conf")


def req(method, path, headers=None, body=None, desc=""):
    url = f"{POLARIS_URL}{path}"
    data = json.dumps(body).encode() if body else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    r = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        resp = urllib.request.urlopen(r)
        resp_body = resp.read().decode()
        print(f"{desc}: success (HTTP {resp.status})")
        return resp.status, json.loads(resp_body) if resp_body else {}
    except urllib.error.HTTPError as e:
        resp_body = e.read().decode()
        print(f"{desc}: skipped (HTTP {e.code}) - {resp_body}")
        return e.code, {}
    except urllib.error.URLError as e:
        print(f"{desc}: FAILED - {e.reason}")
        sys.exit(1)


def get_token(client_id, client_secret, scope="PRINCIPAL_ROLE:ALL"):
    data = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": scope,
    }).encode()
    r = urllib.request.Request(
        f"{POLARIS_URL}/api/catalog/v1/oauth/tokens",
        data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    try:
        resp = urllib.request.urlopen(r)
        body = json.loads(resp.read().decode())
        token = body.get("access_token", "")
        if not token:
            print(f"Failed to parse access token from response: {body}")
            sys.exit(1)
        return token
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        print(f"Token request failed (HTTP {e.code}): {body}")
        sys.exit(1)


def update_spark_conf(credential):
    key = "spark.sql.catalog.lakehouse.credential"
    if not os.path.isfile(SPARK_CONF):
        print(f"WARN: {SPARK_CONF} not found, credential not persisted")
        return
    with open(SPARK_CONF, "r") as f:
        content = f.read()
    pattern = rf"^{re.escape(key)}\s+.*"
    replacement = f"{key}                {credential}"
    if re.search(pattern, content, re.MULTILINE):
        content = re.sub(pattern, replacement, content, flags=re.MULTILINE)
    else:
        content += f"\n{replacement}\n"
    with open(SPARK_CONF, "w") as f:
        f.write(content)
    print(f"Updated {SPARK_CONF} with new credential")


DOCKER_CONTAINERS = os.environ.get("DOCKER_CONTAINERS", "spark-master spark-worker").split()
SPARK_CONF_CONTAINER_PATH = os.environ.get("SPARK_CONF_CONTAINER_PATH", "/opt/spark/conf/spark-defaults.conf")


def docker_cp_conf():
    for container in DOCKER_CONTAINERS:
        try:
            import subprocess
            subprocess.run(
                ["docker", "cp", SPARK_CONF, f"{container}:{SPARK_CONF_CONTAINER_PATH}"],
                check=True, capture_output=True, text=True,
            )
            print(f"  docker cp -> {container} OK")
        except subprocess.CalledProcessError as e:
            print(f"  docker cp -> {container} skipped ({e.stderr.strip()})")


def main():
    print("Starting bootstrap.py: creating catalogs, principals, and roles")

    token = get_token(ADMIN_ID, ADMIN_SECRET)
    auth_headers = {
        "Authorization": f"Bearer {token}",
        "Polaris-Realm": REALM,
    }

    mgmt = "/api/management/v1"

    # Step 1: Delete + recreate spark-user
    req("DELETE", f"{mgmt}/principals/{SPARK_USER}", headers=auth_headers, desc=f"Delete principal {SPARK_USER} (clean slate)")

    print(f"\nCreating {SPARK_USER} principal...")
    status, create_data = req("POST", f"{mgmt}/principals",
                               headers=auth_headers,
                               body={"principal": {"name": SPARK_USER, "type": "service"}},
                               desc=f"Create principal {SPARK_USER}")
    if status >= 400:
        print(f"FAILED: Could not create principal")
        sys.exit(1)
    creds = create_data.get("credentials", {})
    client_id = creds.get("clientId", "")
    client_secret = creds.get("clientSecret", "")
    if not client_id or not client_secret:
        print(f"FAILED: Could not extract credentials from create response: {create_data}")
        sys.exit(1)
    print(f"Extracted initial credential: {client_id}:****")

    # Step 2: Create warehouse catalog
    catalog_body = {
        "catalog": {
            "name": "warehouse",
            "type": "INTERNAL",
            "properties": {"default-base-location": "s3://warehouse"},
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": ["s3://warehouse", "s3://warehouse/*"],
                "region": "us-east-1",
                "endpoint": "http://minio:9000",
                "pathStyleAccess": True,
                "stsUnavailable": True,
            },
        }
    }
    req("POST", f"{mgmt}/catalogs", headers=auth_headers, body=catalog_body, desc="Create warehouse catalog")

    # Step 3: Create principal role + assign
    req("POST", f"{mgmt}/principal-roles", headers=auth_headers,
        body={"principalRole": {"name": "spark-role"}}, desc="Create principal role spark-role")
    req("PUT", f"{mgmt}/principals/{SPARK_USER}/principal-roles", headers=auth_headers,
        body={"principalRole": {"name": "spark-role"}}, desc=f"Assign spark-role to {SPARK_USER}")

    # Step 4: Create catalog role + assign
    req("POST", f"{mgmt}/catalogs/warehouse/catalog-roles", headers=auth_headers,
        body={"catalogRole": {"name": "warehouse-role"}}, desc="Create catalog role warehouse-role")
    req("PUT", f"{mgmt}/principal-roles/spark-role/catalog-roles/warehouse", headers=auth_headers,
        body={"catalogRole": {"name": "warehouse-role"}}, desc="Assign warehouse-role to spark-role")

    # Step 5: Grant access
    req("PUT", f"{mgmt}/catalogs/warehouse/catalog-roles/warehouse-role/grants", headers=auth_headers,
        body={"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}, desc="Grant CATALOG_MANAGE_CONTENT")

    # Step 6: Rotate credentials
    print(f"\nActivating credentials for {SPARK_USER}...")
    spark_token = get_token(client_id, client_secret)
    rotate_status, rotate_data = req("POST", f"{mgmt}/principals/{SPARK_USER}/rotate",
                                      headers={"Authorization": f"Bearer {spark_token}", "Polaris-Realm": REALM},
                                      desc="Rotate credentials")
    if rotate_status >= 400:
        print(f"Failed to rotate credentials: {rotate_data}")
        sys.exit(1)
    rot_creds = rotate_data.get("credentials", {})
    rot_client_id = rot_creds.get("clientId", "")
    rot_client_secret = rot_creds.get("clientSecret", "")
    if not rot_client_id or not rot_client_secret:
        print(f"Failed to extract rotated credentials: {rotate_data}")
        sys.exit(1)
    rotate_code = f"{rot_client_id}:{rot_client_secret}"
    print(f"Activated credential: {rot_client_id}:****")

    # Step 7: Update spark-defaults.conf and copy to running containers
    update_spark_conf(rotate_code)
    docker_cp_conf()

    print(f"\nBootstrap complete. Credential written to {SPARK_CONF}")


if __name__ == "__main__":
    main()
