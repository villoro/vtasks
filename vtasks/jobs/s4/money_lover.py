import io
import re

import pandas as pd
from prefect import flow
from prefect import task

from vtasks.common import s4
from vtasks.common.duck import write_df
from vtasks.common.logs import get_logger

PATH_ML = "money_lover"
REGEX_MONEY_LOVER = (
    r"^(MoneyLover-)?(?P<date>\d{4}-\d{2}-\d{2})( \((?P<num>\d+)\))?(.xls|.csv)$"
)

SCHEMA_OUT = "raw__s4"
TABLE_OUT = "money_lover"

FLOW_NAME = "s4.money_lover"


def sort_key(filename):
    """Sort by date and then by the duplicate number (if any)"""
    groups = re.match(REGEX_MONEY_LOVER, filename).groupdict()
    return groups["date"], int(groups["num"] or 0)


@task(name=f"{FLOW_NAME}.get_files")
def get_files():
    logger = get_logger()
    logger.info(
        f"Looking for money lover files in {PATH_ML=} that match {REGEX_MONEY_LOVER=}"
    )

    # Only files directly in the folder, not the yearly parquet backups
    prefix = f"{PATH_ML}/"
    names = [key[len(prefix) :] for key in s4.ls(prefix)]
    files = [x for x in names if "/" not in x and re.match(REGEX_MONEY_LOVER, x)]

    logger.info(f"{len(files)} money lover files found")
    return sorted(files, key=sort_key)


def infer_separator(data):
    logger = get_logger()
    logger.info("Inferring the csv separator")

    text = data.decode("utf-8")
    num_colon = text.count(",")
    num_semicolon = text.count(";")
    separator = "," if num_colon > num_semicolon else ";"

    logger.info(f"{separator=} ({num_colon=}, {num_semicolon=})")
    return separator


@task(name=f"{FLOW_NAME}.read_file")
def read_file(key):
    logger = get_logger()

    data = s4.read_file(key)
    sep = infer_separator(data)

    logger.info(f"Parsing {key=} as csv")
    with io.BytesIO(data) as stream:
        return pd.read_csv(stream, index_col=0, sep=sep)


@task(name=f"{FLOW_NAME}.backup_csv")
def backup_csv(df, filename):
    logger = get_logger()

    match = re.match(REGEX_MONEY_LOVER, filename)
    if not match:
        logger.error(
            f"Wrong money lover file {filename=} doesn't follow {REGEX_MONEY_LOVER=}"
        )
        return False

    file_date = match.groupdict().get("date")
    key_parquet = f"{PATH_ML}/{file_date[:4]}/{file_date}.parquet"
    logger.info(f"Backing up {filename=} as {key_parquet=}")
    s4.write_parquet(df, key_parquet)
    return True


@task(name=f"{FLOW_NAME}.export_last_file")
def export_last_file(df, key):
    get_logger().info(f"Exporting {key=} to {SCHEMA_OUT}.{TABLE_OUT}")
    df["_source"] = f"s4:/{key}"
    write_df(df, SCHEMA_OUT, TABLE_OUT)


@task(name=f"{FLOW_NAME}.remove_files")
def remove_files(files):
    logger = get_logger()

    logger.info(f"Removing {len(files) - 1} money lover files")
    for file in files[:-1]:
        s4.delete_file(f"{PATH_ML}/{file}")


@flow(name=f"{FLOW_NAME}")
def export_money_lover():
    logger = get_logger()

    if not (files := get_files()):
        logger.info("There are no files to process")
        return False

    filename = files[-1]
    key = f"{PATH_ML}/{filename}"

    df = read_file(key)
    backup_csv(df, filename)
    export_last_file(df, key)

    remove_files(files)
    return True


if __name__ == "__main__":
    export_money_lover()
