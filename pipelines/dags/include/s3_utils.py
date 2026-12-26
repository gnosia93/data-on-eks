from __future__ import annotations

import logging

import boto3
import requests
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)


def s3_object_exists(bucket: str, key: str) -> bool:
    try:
        boto3.client("s3").head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def copy_url_to_s3(url: str, bucket: str, key: str, overwrite: bool = False) -> str:
    """HTTP 파일을 디스크에 저장하지 않고 S3 로 스트리밍 업로드한다. 이미 있으면 건너뛴다."""
    uri = f"s3://{bucket}/{key}"
    if not overwrite and s3_object_exists(bucket, key):
        log.info("skip (already exists): %s", uri)
        return uri

    log.info("download %s -> %s", url, uri)
    with requests.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        resp.raw.decode_content = True
        boto3.client("s3").upload_fileobj(resp.raw, bucket, key)
    return uri


def count_objects(bucket: str, prefix: str, suffix: str = ".parquet") -> int:
    paginator = boto3.client("s3").get_paginator("list_objects_v2")
    n = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        n += sum(1 for o in page.get("Contents", []) if o["Key"].endswith(suffix))
    return n


def read_json(bucket: str, key: str) -> dict:
    import json

    body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body)
