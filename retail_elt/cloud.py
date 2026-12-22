"""Optional Snowflake/S3 daily synthetic batch loader.

Cloud code has not been executed here; requires provisioned AWS/Snowflake accounts.
"""
from datetime import date
import hashlib
import os
from pathlib import Path
import tempfile

from .source import generate, SOURCES


def copy_sql(entity: str, day: str) -> str:
    if entity not in SOURCES:
        raise ValueError("Unknown source")
    day = date.fromisoformat(day).isoformat()
    # entity is a closed enum, date validated as ISO before SQL generation.
    return f"""
    COPY INTO RETAIL.RAW.{entity.upper()} (payload, source_filename, source_row, loaded_at)
    FROM (SELECT $1, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, CURRENT_TIMESTAMP()
          FROM @RETAIL.RAW.RETAIL_STAGE/{entity}/date={day}/)
    FILE_FORMAT=(FORMAT_NAME=RETAIL.RAW.JSON_FORMAT)
    ON_ERROR=ABORT_STATEMENT
    """


def load_cloud_batch(day: str):
    import boto3
    from botocore.exceptions import ClientError
    import snowflake.connector

    bucket = os.environ["RETAIL_S3_BUCKET"]
    s3 = boto3.client("s3")
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp)
        for entity, path in generate(day, root).items():
            key = "retail/" + path.relative_to(root).as_posix()
            data = path.read_bytes()
            sha = hashlib.sha256(data).hexdigest()
            try:
                s3.put_object(
                    Bucket=bucket, Key=key, Body=data, Metadata={"sha256": sha},
                    ContentType="application/x-ndjson", IfNoneMatch="*",
                )
            except ClientError as exc:
                if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 412:
                    raise
                existing = s3.head_object(Bucket=bucket, Key=key)
                if existing.get("Metadata", {}).get("sha256") != sha:
                    raise ValueError(f"Existing object hash differs: {key}") from exc
    # A least-privilege Snowflake service user; prefer key pair auth in deployment.
    # With no configured private key, use an environment-provided token/password.
    auth = {}
    if os.environ.get("SNOWFLAKE_PRIVATE_KEY_FILE"):
        auth["private_key_file"] = os.environ["SNOWFLAKE_PRIVATE_KEY_FILE"]
        auth["private_key_file_pwd"] = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
    else:
        auth["password"] = os.environ["SNOWFLAKE_PASSWORD"]
    with snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse="RETAIL_WH", database="RETAIL", schema="RAW", **auth,
    ) as conn:
        with conn.cursor() as cur:
            for entity in SOURCES:
                cur.execute(copy_sql(entity, day))
                print(entity, cur.fetchall())
