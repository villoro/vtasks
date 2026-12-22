# Healthchecks.io pings for the hourly run: an e-mail when a run fails or doesn't happen at all.
#
# The ping URL comes from `HC_PING_URL`, which only the NAS worker has (vnas repo, `stacks/prefect-worker`; the check
# itself is `vtasks-hourly` in vnas' `stacks/alerts/checks.json`). Without it (locally, in CI) pings are no-ops.
# A ping never raises: alerting must not break the run it reports on.
import os

import backoff
import requests

from vtasks.common.logs import get_logger

# Healthchecks keeps up to 100 kB per ping; the e-mail only needs the start of it
MAX_BODY = 10_000


@backoff.on_exception(backoff.expo, requests.RequestException, max_tries=3)
def _post(url, body):
    requests.post(url, data=body.encode(), timeout=10).raise_for_status()


def ping(kind="", body=""):
    """`kind` is "" (success), "start" or "fail". `body` is shown in the Healthchecks e-mail and dashboard."""

    if not (url := os.environ.get("HC_PING_URL")):
        return

    if kind:
        url = f"{url.rstrip('/')}/{kind}"

    if len(body) > MAX_BODY:
        body = body[:MAX_BODY] + "\n[...] (cut, the full message is in Prefect)"

    try:
        _post(url, body)
    except requests.RequestException as e:
        get_logger().warning(f"Healthchecks ping failed ({kind=}): {e}")
