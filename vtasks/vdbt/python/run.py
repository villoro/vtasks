import os

from prefect import flow
from prefect import task

from vtasks.common import paths
from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret
from vtasks.vdbt.python import dbt_utils


def set_dbt_env(target):
    """
    Set environment variables for dbt depending on target.
    Only the `local` target uses a DuckDB file (PATH_DUCKDB). The `md` target talks to MotherDuck
    and must never get a local path, so nothing is set (and nothing is logged) for it.
    """

    logger = get_logger()

    if target != "local":
        logger.info(
            f"{target=} does not use a local DuckDB file, not setting PATH_DUCKDB"
        )
        return

    env_var_name = "PATH_DUCKDB"
    path = paths.get_duckdb_path(paths.FILE_DUCKDB)
    logger.info(f"Setting {env_var_name}={path}")
    os.environ[env_var_name] = path


def set_motherduck_token():
    """
    The `md` target connects to `md:villoro`, which reads the token from the environment.
    Without it DuckDB tries an interactive browser login and the run hangs and fails.
    """

    if not os.environ.get("motherduck_token"):
        os.environ["motherduck_token"] = read_secret("MOTHERDUCK_TOKEN")


@task(name="dbt.clean")
def clean():
    """Clean temporary paths"""
    dbt_utils.run_dbt_command(["clean"])


@task(name="dbt.deps")
def deps():
    """Install DBT dependencies"""
    dbt_utils.run_dbt_command(["deps"])


@task(name="dbt.debug")
def run_debug():
    """Check for DBT problems"""
    dbt_utils.run_dbt_command(["debug"])


@task(name="dbt.build")
def build(select, exclude, store_failures, target=None):
    command = ["build"]

    if select:
        command += ["--select", select]
    if exclude:
        command += ["--exclude", exclude]
    if store_failures:
        command += ["--store-failures"]
    if target:
        command += ["--target", target]

    dbt_utils.run_dbt_command(command)


@task(name="dbt.freshness")
def freshness(target=None):
    command = ["source", "freshness"]
    if target:
        command += ["--target", target]

    dbt_utils.run_dbt_command(command)


@flow(name="dbt")
def run_dbt(select=None, exclude=None, debug=False, store_failures=True, target=None):
    """Run all DBT commands"""

    logger = get_logger()

    # Clean commands (in some cases it includes unwanted quotation marks)
    select = select.strip('"') if select is not None else None
    exclude = exclude.strip('"') if exclude is not None else None

    # Infer target if needed
    if target is None:
        target = "md" if paths.is_pro() else "local"
        logger.info(f"Using {target=}")

    # On the NAS everything must go to MotherDuck: a local DuckDB file there would be silent data loss
    if paths.is_pro() and target != "md":
        raise ValueError(f"On the NAS dbt must use target='md', got {target=}")

    set_dbt_env(target)

    if target == "md":
        set_motherduck_token()

    clean()
    deps()

    if debug:
        run_debug()

    build(select, exclude, store_failures, target)
    freshness(target)


if __name__ == "__main__":
    run_dbt()
