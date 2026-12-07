import io

import backoff
import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError

from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret

ENDPOINT = "https://s3.eu-barcelona-1.megas4.com"
BUCKET = "vtasks"

S3_CLIENT = None


def get_s3():
    """Creates (once) a boto3 client for MEGA S4"""

    global S3_CLIENT
    if S3_CLIENT is None:
        get_logger().info(f"Initializing S3 client for {ENDPOINT=}")
        S3_CLIENT = boto3.client(
            "s3",
            endpoint_url=ENDPOINT,
            aws_access_key_id=read_secret("S4_ACCESS_KEY"),
            aws_secret_access_key=read_secret("S4_SECRET_KEY"),
            config=Config(retries={"max_attempts": 5, "mode": "standard"}),
        )
    return S3_CLIENT


def _retry(func):
    return backoff.on_exception(
        backoff.expo, ClientError, max_tries=3, giveup=_is_client_error
    )(func)


def _is_client_error(error):
    """4xx errors (not found, forbidden...) won't be fixed by retrying"""
    return 400 <= error.response["ResponseMetadata"]["HTTPStatusCode"] < 500


def file_exists(key):
    try:
        get_s3().head_object(Bucket=BUCKET, Key=key)
    except ClientError as error:
        if _is_client_error(error):
            return False
        raise
    return True


def ls(prefix):
    """List all keys under a prefix"""
    paginator = get_s3().get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET, Prefix=prefix)
    return [obj["Key"] for page in pages for obj in page.get("Contents", [])]


@_retry
def read_file(key):
    return get_s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()


@_retry
def write_file(data, key):
    get_s3().put_object(Bucket=BUCKET, Key=key, Body=data)


def read_parquet(key, **kwargs):
    with io.BytesIO(read_file(key)) as stream:
        return pd.read_parquet(stream, **kwargs)


def write_parquet(df, key, **kwargs):
    with io.BytesIO() as stream:
        df.to_parquet(stream, **kwargs)
        write_file(stream.getvalue(), key)
