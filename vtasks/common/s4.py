import io

import backoff
import boto3
import pandas as pd
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.exceptions import ConnectionError as BotoConnectionError

from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret

# Any S4 region can serve any bucket. The first one is the primary,
# the rest are only used if the previous ones can't be reached
ENDPOINTS = [
    "https://s3.eu-barcelona-1.megas4.com",
    "https://s3.eu-barcelona-2.megas4.com",
    "https://s3.eu-amsterdam-1.megas4.com",
    "https://s3.eu-amsterdam-2.megas4.com",
    "https://s3.eu-luxembourg-1.megas4.com",
    "https://s3.eu-luxembourg-2.megas4.com",
    "https://s3.eu-paris-1.megas4.com",
    "https://s3.eu-paris-2.megas4.com",
]
BUCKET = "vtasks"

CONFIG = Config(
    connect_timeout=10,
    read_timeout=60,
    retries={"max_attempts": 5, "mode": "standard"},
)

S4_CLIENT = None


def _connect():
    """Return a client for the first endpoint that can be reached.

    Only connection problems move on to the next region.
    Any other error (bad credentials, missing bucket...) is raised right away.
    """

    def _create_client(endpoint):
        return boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=read_secret("S4_ACCESS_KEY"),
            aws_secret_access_key=read_secret("S4_SECRET_KEY"),
            config=CONFIG,
        )

    logger = get_logger()

    for endpoint in ENDPOINTS:
        logger.info(f"Connecting to S4 using {endpoint=} and {BUCKET=}")
        client = _create_client(endpoint)
        try:
            client.head_bucket(Bucket=BUCKET)
        except BotoConnectionError as error:
            logger.warning(f"{endpoint=} unreachable: {error}")
            continue

        logger.info(f"Connected to S4 using {endpoint=}")
        return client

    raise RuntimeError(f"S4 is unreachable in all of {ENDPOINTS=}")


def get_s4():
    """Get the S4 client, created (once) on the first available endpoint"""

    global S4_CLIENT
    if S4_CLIENT is None:
        S4_CLIENT = _connect()
    return S4_CLIENT


def _is_client_error(error):
    """4xx errors (not found, forbidden...) won't be fixed by retrying"""
    return 400 <= error.response["ResponseMetadata"]["HTTPStatusCode"] < 500


_retry = backoff.on_exception(
    backoff.expo, ClientError, max_tries=3, giveup=_is_client_error
)


def file_exists(key):
    get_logger().info(f"Checking if {key=} exists in S4")
    try:
        get_s4().head_object(Bucket=BUCKET, Key=key)
    except ClientError as error:
        if _is_client_error(error):
            return False
        raise
    return True


def ls(prefix):
    """List all keys under a prefix"""
    get_logger().info(f"Listing keys in S4 with {prefix=}")
    paginator = get_s4().get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET, Prefix=prefix)
    return [obj["Key"] for page in pages for obj in page.get("Contents", [])]


@_retry
def read_file(key):
    get_logger().info(f"Reading {key=} from S4")
    return get_s4().get_object(Bucket=BUCKET, Key=key)["Body"].read()


@_retry
def write_file(data, key):
    get_logger().info(f"Writing {key=} to S4 ({len(data) / 1024:.1f} KB)")
    get_s4().put_object(Bucket=BUCKET, Key=key, Body=data)


def delete_file(key):
    get_logger().info(f"Deleting {key=} from S4")
    get_s4().delete_object(Bucket=BUCKET, Key=key)


def read_parquet(key, **kwargs):
    with io.BytesIO(read_file(key)) as stream:
        return pd.read_parquet(stream, **kwargs)


def write_parquet(df, key, **kwargs):
    with io.BytesIO() as stream:
        df.to_parquet(stream, **kwargs)
        write_file(stream.getvalue(), key)
