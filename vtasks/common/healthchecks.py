# Healthchecks.io pings for the hourly run: an e-mail when a run fails or doesn't happen at all.
#
# The ping URL is the secret `HC_PING_URL` (secrets.yaml); the check is `vtasks-hourly` in the vnas repo
# (`stacks/alerts/checks.json`). The URL is the only credential a ping needs. Pings only happen on the NAS (`is_pro`):
# locally and in CI (which also has the secrets and runs the hourly flow) they are no-ops.
# A ping that still fails after the retries raises: a run that can't alert is a failure worth seeing in Prefect.
import backoff
import requests

from vtasks.common.logs import get_logger
from vtasks.common.paths import is_pro
from vtasks.common.secrets import read_secret

# Healthchecks keeps up to 100 kB per ping; the e-mail only needs the start of it
MAX_BODY = 10_000


@backoff.on_exception(backoff.expo, requests.RequestException, max_tries=3)
def _post(url, body):
    requests.post(url, data=body.encode(), timeout=10).raise_for_status()


def ping(kind="", body=""):
    """`kind` is "" (success), "start" or "fail". `body` is shown in the Healthchecks e-mail and dashboard."""

    if not is_pro():
        get_logger().warning(
            f"Not on the NAS: skipping the Healthchecks ping ({kind=})"
        )
        return

    url = read_secret("HC_PING_URL")

    if kind:
        url = f"{url.rstrip('/')}/{kind}"

    if len(body) > MAX_BODY:
        body = body[:MAX_BODY] + "\n[...] (cut, the full message is in Prefect)"

    _post(url, body)
