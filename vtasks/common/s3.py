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
    "https://s3.eu-luxembourg-1.megas4.com",
]
BUCKET = "vtasks"

CONFIG = Config(
    connect_timeout=10,
    read_timeout=60,
    retries={"max_attempts": 5, "mode": "standard"},
)

S3_CLIENTS = {}


def get_s3(endpoint=ENDPOINTS[0]):
    """Creates (once per endpoint) a boto3 client for MEGA S4"""

    if endpoint not in S3_CLIENTS:
        get_logger().info(f"Initializing S3 client for {endpoint=}")
        S3_CLIENTS[endpoint] = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=read_secret("S4_ACCESS_KEY"),
            aws_secret_access_key=read_secret("S4_SECRET_KEY"),
            config=CONFIG,
        )
    return S3_CLIENTS[endpoint]


def _call(operation, **kwargs):
    """Call a boto3 operation, trying the next endpoint if one is unreachable"""

    logger = get_logger()

    for i, endpoint in enumerate(ENDPOINTS):
        try:
            return getattr(get_s3(endpoint), operation)(Bucket=BUCKET, **kwargs)

        except BotoConnectionError as error:
            logger.warning(f"{endpoint=} unreachable in {operation=}: {error}")
            if i == len(ENDPOINTS) - 1:
                raise


def _is_client_error(error):
    """4xx errors (not found, forbidden...) won't be fixed by retrying"""
    return 400 <= error.response["ResponseMetadata"]["HTTPStatusCode"] < 500


_retry = backoff.on_exception(
    backoff.expo, ClientError, max_tries=3, giveup=_is_client_error
)


def file_exists(key):
    try:
        _call("head_object", Key=key)
    except ClientError as error:
        if _is_client_error(error):
            return False
        raise
    return True


def ls(prefix):
    """List all keys under a prefix"""

    keys, token = [], None
    while True:
        extra = {"ContinuationToken": token} if token else {}
        response = _call("list_objects_v2", Prefix=prefix, **extra)
        keys += [obj["Key"] for obj in response.get("Contents", [])]

        if not response.get("IsTruncated"):
            return keys
        token = response["NextContinuationToken"]


@_retry
def read_file(key):
    return _call("get_object", Key=key)["Body"].read()


@_retry
def write_file(data, key):
    _call("put_object", Key=key, Body=data)


def read_parquet(key, **kwargs):
    with io.BytesIO(read_file(key)) as stream:
        return pd.read_parquet(stream, **kwargs)


def write_parquet(df, key, **kwargs):
    with io.BytesIO() as stream:
        df.to_parquet(stream, **kwargs)
        write_file(stream.getvalue(), key)
