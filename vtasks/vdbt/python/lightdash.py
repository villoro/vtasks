import asyncio
import hashlib
import os
import shutil
import signal
import subprocess
import time
from contextlib import contextmanager
from contextlib import suppress
from pathlib import Path
from tempfile import gettempdir
from tempfile import NamedTemporaryFile
from urllib.parse import quote

import yaml
from prefect import flow
from prefect import task

from vtasks.common import paths
from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret
from vtasks.vdbt.python.paths import PATH_DBT

# Seconds each command may run before it is killed
TIMEOUT_DEPS = 120
TIMEOUT_DEPLOY = 300
TIMEOUT_UPLOAD = 120

# How long to wait for a publish that is already running (the manual deployment and the hourly run share a worker)
LOCK_WAIT_SECONDS = 300
FILE_LOCK = Path(gettempdir()) / "vtasks-lightdash.lock"

# Hash of the last successful publish. It lives in the folder the NAS worker mounts from the SSD, so it survives
# restarts of the container (the flow only publishes on the NAS, see `deploy_lightdash`).
FILE_PUBLISHED = paths.PATH_DATA_NAS / ".lightdash-published"

# A line longer than the default 64 KiB limit of asyncio streams would abort the command
STREAM_LIMIT = 1 << 20

PUBLISH_INPUTS = (
    "dbt_project.yml",
    "profiles.yml",
    "packages.yml",
    "dependencies.yml",
    "package-lock.yml",
    "selectors.yml",
    "lightdash.config.yml",
    "analyses",
    "models",
    "macros",
    "seeds",
    "snapshots",
    "tests",
    "lightdash",
    # Docs and the helper scripts (deploy, preview, screenshots) are not published
    ":(exclude)lightdash/*.md",
    ":(exclude)lightdash/*.sh",
    ":(exclude)lightdash/*.py",
)


async def stream_command(command, env, timeout):
    """Run a command, stream its output to the Prefect logs (secrets redacted) and fail if it fails."""
    logger = get_logger()
    label = " ".join(command[:2])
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
        limit=STREAM_LIMIT,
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

    def kill_group():
        # The group outlives its leader while any child is alive (for example one that still holds stdout)
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)

    try:
        try:
            status = await asyncio.wait_for(consume_output(), timeout=timeout)
        except asyncio.TimeoutError:
            raise RuntimeError(f"{label} timed out after {timeout}s") from None
        if status:
            raise RuntimeError(f"{label} exited with status {status}")
    except BaseException:
        kill_group()
        try:
            await asyncio.wait_for(process.communicate(), timeout=5)
        except (asyncio.TimeoutError, OSError) as exc:
            # asyncio.TimeoutError has no message: log the type too
            logger.warning(f"Could not finish cleaning up {label}: {exc!r}")
        raise
    else:
        # Success: don't leave background children of the command running
        kill_group()


def command_env(motherduck_token=None):
    env = os.environ.copy()
    # Only what the commands need: not the master key of the vtasks secrets, and one spelling of the token
    for name in ("VTASKS_TOKEN", "MOTHERDUCK_TOKEN", "motherduck_token"):
        env.pop(name, None)
    env["CI"] = "true"
    # The CLI reports usage to analytics.lightdash.com unless told not to
    env["LIGHTDASH_CLI_ANALYTICS_DISABLED"] = "true"
    if motherduck_token:
        env["MOTHERDUCK_TOKEN"] = motherduck_token
    return env


def check_tools():
    """Fail with a clear message if the worker image does not have what the publish needs."""
    missing = [tool for tool in ("lightdash", "dbt") if shutil.which(tool) is None]
    if missing:
        raise RuntimeError(
            f"{' and '.join(missing)} not found in the worker. Rebuild and deploy the "
            "prefect-worker stack (vnas repo) before enabling Lightdash publishing"
        )


def cli_version():
    return subprocess.check_output(
        ["lightdash", "--version"],
        text=True,
        timeout=60,
        env=command_env(),
    ).strip()


def content_hash(project):
    """Hash of everything that is published: the dbt project (models, metrics, macros, charts and
    dashboards), where it is published to and the CLI that publishes it."""
    digest = hashlib.sha256()
    digest.update(
        f"{project}\n{os.environ.get('LIGHTDASH_URL', '')}\n{cli_version()}\n".encode()
    )
    filenames = subprocess.check_output(
        ["git", "ls-files", "-z", "--", *PUBLISH_INPUTS], cwd=PATH_DBT, timeout=30
    )
    for name in sorted(filter(None, filenames.split(b"\0"))):
        if name == b"package-lock.yml":
            # dbt deps can rewrite this in the hourly checkout. Use the committed pin.
            contents = subprocess.check_output(
                ["git", "show", "HEAD:./package-lock.yml"], cwd=PATH_DBT, timeout=30
            )
        else:
            contents = Path(PATH_DBT, os.fsdecode(name)).read_bytes()
        if name == b"dbt_project.yml":
            project_config = yaml.safe_load(contents)
            project_config.pop("version", None)
            contents = yaml.safe_dump(project_config, sort_keys=False).encode()
        digest.update(name + b"\0" + hashlib.sha256(contents).digest())
    return digest.hexdigest()


def read_published():
    with suppress(OSError):
        return FILE_PUBLISHED.read_text().strip()
    return None


def write_published(digest):
    logger = get_logger()
    temporary_path = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=FILE_PUBLISHED.parent, delete=False
        ) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(digest + "\n")
        temporary_path.replace(FILE_PUBLISHED)
    except OSError as e:
        logger.warning(
            f"Could not store the published hash, the next run will publish again: {e}"
        )
    finally:
        if temporary_path is not None:
            with suppress(OSError):
                temporary_path.unlink()


@contextmanager
def publish_lock(wait_seconds):
    """One publish at a time (the manual deployment and the hourly run share the same worker container)."""
    import fcntl

    logger = get_logger()
    deadline = time.monotonic() + wait_seconds
    with FILE_LOCK.open("a") as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"Another Lightdash publish has been running for over {wait_seconds}s"
                    ) from None
                logger.info("Another Lightdash publish is running, waiting for it")
                time.sleep(min(5, remaining))
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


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
                TIMEOUT_DEPS,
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
    asyncio.run(stream_command(command, env, TIMEOUT_DEPLOY))


@task(name="lightdash.deploy.content", retries=1, retry_delay_seconds=30)
def upload_content(project):
    command = ["lightdash", "upload", "--project", project, "--force"]
    asyncio.run(stream_command(command, command_env(), TIMEOUT_UPLOAD))


@flow(name="lightdash.deploy")
def deploy_lightdash(force: bool = False):
    """Publish the dbt semantic layer and the Git-managed Lightdash content.

    The hourly run calls it without arguments and it only publishes if something changed since the last
    successful publish (upload --force rewrites every chart, so doing it every hour would only add noise
    and discard edits made in the UI). The unscheduled deployment passes force=True.
    """
    logger = get_logger()
    if not paths.is_pro():
        logger.info("Lightdash publishing runs on the NAS")
        return
    if not os.environ.get("LIGHTDASH_API_KEY"):
        logger.info(
            "Lightdash publishing is disabled until LIGHTDASH_API_KEY is configured"
        )
        return
    project = os.environ.get("LIGHTDASH_PROJECT")
    if not project:
        raise RuntimeError("LIGHTDASH_PROJECT is not set in the worker")
    check_tools()

    with publish_lock(LOCK_WAIT_SECONDS):
        # Hashed inside the lock: another run may have just published the same content
        digest = content_hash(project)
        if not force and digest == read_published():
            logger.info("Lightdash content unchanged since the last publish, skipping")
            return

        logger.info(f"Publishing Lightdash project {project} ({force=})")
        # A failed publish may already have changed Lightdash. Invalidate the old hash first.
        FILE_PUBLISHED.unlink(missing_ok=True)
        deploy_semantic_layer(project)
        upload_content(project)
        # Only after both steps worked, so a failure is retried at the next run
        write_published(digest)
