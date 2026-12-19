import asyncio
import os
import signal
import subprocess
from contextlib import suppress
from pathlib import Path
from tempfile import gettempdir
from urllib.parse import quote

from prefect import flow
from prefect import task

from vtasks.common import paths
from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret
from vtasks.vdbt.python.paths import PATH_DBT


async def stream_command(command, env):
    logger = get_logger()
    secrets = [
        env[name] for name in ("LIGHTDASH_API_KEY", "MOTHERDUCK_TOKEN") if env.get(name)
    ]
    process = await asyncio.create_subprocess_exec(
        *command,
        cwd=PATH_DBT,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )

    async def consume_output():
        async for line in process.stdout:
            message = line.decode(errors="replace").rstrip()
            for secret in secrets:
                message = message.replace(secret, "[redacted]").replace(
                    quote(secret, safe=""), "[redacted]"
                )
            if message:
                logger.info(message)
        return await process.wait()

    try:
        status = await asyncio.wait_for(consume_output(), timeout=600)
    except BaseException:
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        # Drain the pipe so the subprocess transport can finish closing.
        await process.communicate()
        raise

    if status:
        raise RuntimeError(f"{' '.join(command[:2])} exited with status {status}")


def command_env(motherduck_token=None):
    env = os.environ.copy()
    for name in ("VTASKS_TOKEN", "MOTHERDUCK_TOKEN", "motherduck_token"):
        env.pop(name, None)
    env["CI"] = "true"
    if motherduck_token:
        env["MOTHERDUCK_TOKEN"] = motherduck_token
    return env


@task(name="lightdash.deploy.semantic_layer")
def deploy_semantic_layer(project):
    token = (
        os.environ.get("MOTHERDUCK_TOKEN")
        or os.environ.get("motherduck_token")
        or read_secret("MOTHERDUCK_TOKEN")
    )
    env = command_env(token)
    if not Path(PATH_DBT, "dbt_packages").is_dir():
        asyncio.run(
            stream_command(
                ["dbt", "deps", "--project-dir", PATH_DBT, "--profiles-dir", PATH_DBT],
                env,
            )
        )
    command = [
        "lightdash",
        "deploy",
        "--project",
        project,
        "--assume-yes",
        "--project-dir",
        PATH_DBT,
        "--profiles-dir",
        PATH_DBT,
        "--target",
        "lightdash",
    ]
    asyncio.run(stream_command(command, env))


@task(name="lightdash.deploy.content", retries=1, retry_delay_seconds=30)
def upload_content(project):
    command = ["lightdash", "upload", "--project", project, "--force"]
    asyncio.run(stream_command(command, command_env()))


@flow(name="lightdash.deploy")
def deploy_lightdash():
    """Publish the dbt semantic layer and the Git-managed Lightdash content."""
    logger = get_logger()
    if not paths.is_pro():
        logger.info("Lightdash publishing runs on the NAS")
        return
    if not os.environ.get("LIGHTDASH_API_KEY"):
        logger.info(
            "Lightdash publishing is disabled until LIGHTDASH_API_KEY is configured"
        )
        return

    import fcntl

    # The manual deployment and hourly subflow share the same worker container.
    project = os.environ["LIGHTDASH_PROJECT"]
    with (Path(gettempdir()) / "vtasks-lightdash.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        logger.info(f"Publishing Lightdash project {project}")
        deploy_semantic_layer(project)
        upload_content(project)
