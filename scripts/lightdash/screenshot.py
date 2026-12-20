# /// script
# requires-python = ">=3.10"
# dependencies = ["playwright==1.49.1"]
# ///
# Screenshot Lightdash dashboards, to review a preview (or production) without opening the browser.
#
#     uv run --script scripts/lightdash/screenshot.py <project uuid> [dashboard slug ...] [--out DIR]
#
# Logs in with LIGHTDASH_EMAIL and LIGHTDASH_PASSWORD: the UI does not accept personal access tokens. LIGHTDASH_URL
# defaults to http://vnas:5011. Uses the installed Google Chrome, or the Playwright Chromium
# (`uvx playwright@1.49.1 install chromium`). Without slugs it takes every dashboard in vtasks/vdbt/lightdash.
# Dashboards with tabs get one PNG per tab.
import argparse
import os
import sys
from pathlib import Path

from playwright.sync_api import Error
from playwright.sync_api import sync_playwright

PATH_DASHBOARDS = (
    Path(__file__).parents[2] / "vtasks" / "vdbt" / "lightdash" / "dashboards"
)
URL = os.environ.get("LIGHTDASH_URL", "http://vnas:5011").rstrip("/")


def local_slugs():
    slugs = []
    for path in sorted(PATH_DASHBOARDS.glob("*.yml")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("slug: "):
                slugs.append(line.removeprefix("slug: ").strip())
    return slugs


def launch(playwright):
    try:
        return playwright.chromium.launch(channel="chrome")
    except Error:
        return playwright.chromium.launch()


def load_every_tile(page, width, wait_ms):
    """Charts only render while they are inside the viewport, so grow it to the height of the whole dashboard."""
    height = 0
    while (
        new_height := page.evaluate("document.documentElement.scrollHeight")
    ) > height:
        height = new_height
        page.set_viewport_size({"width": width, "height": height})
        page.wait_for_timeout(2000)
    page.wait_for_timeout(wait_ms)


def main():
    parser = argparse.ArgumentParser(description="Screenshot Lightdash dashboards")
    parser.add_argument("project", help="project uuid (the preview, or production)")
    parser.add_argument("slugs", nargs="*", help="dashboard slugs (default: all)")
    parser.add_argument("--out", default="lightdash-screenshots", help="output folder")
    parser.add_argument("--width", type=int, default=1600)
    parser.add_argument(
        "--wait", type=int, default=8, help="seconds for the charts to render"
    )
    parser.add_argument("--dark", action="store_true", help="dark color scheme")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = launch(playwright)
        context = browser.new_context(
            viewport={"width": args.width, "height": 1000},
            color_scheme="dark" if args.dark else "light",
        )
        login = context.request.post(
            f"{URL}/api/v1/login",
            data={
                "email": os.environ["LIGHTDASH_EMAIL"],
                "password": os.environ["LIGHTDASH_PASSWORD"],
            },
        )
        if not login.ok:
            sys.exit(f"Login failed ({login.status}): {login.text()[:200]}")

        page = context.new_page()
        for slug in args.slugs or local_slugs():
            # One screenshot per tab (`<slug>-<tab>.png`), or `<slug>.png` for a dashboard without tabs
            dashboard = context.request.get(
                f"{URL}/api/v1/dashboards/{slug}", params={"projectUuid": args.project}
            )
            if not dashboard.ok:
                sys.exit(f"Dashboard {slug} not found ({dashboard.status})")
            tabs = sorted(dashboard.json()["results"]["tabs"], key=lambda t: t["order"])
            views = [
                (f"/tabs/{t['uuid']}", f"{slug}-{t['name'].lower().replace(' ', '-')}")
                for t in tabs
            ]
            for suffix, name in views or [("", slug)]:
                page.set_viewport_size({"width": args.width, "height": 1000})
                page.goto(
                    f"{URL}/projects/{args.project}/dashboards/{slug}/view{suffix}",
                    wait_until="networkidle",
                    timeout=90_000,
                )
                load_every_tile(page, args.width, args.wait * 1000)
                path = out / f"{name}.png"
                page.screenshot(path=path)
                print(path)
        browser.close()


if __name__ == "__main__":
    main()
