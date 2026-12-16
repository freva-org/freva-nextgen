"""The API reference page and the static files it needs.

``/api/freva-nextgen/help`` shows the API reference (Scalar) for the
OpenAPI schema at ``/api/freva-nextgen/help/openapi.json``. The page's
files have generic names (``api-reference.js``, ``logo.png``) and are
served by freva-rest under ``/api/freva-nextgen/static/``, unless
``static_url`` (``API_STATIC_URL``) names another place serving the same
names, e.g. a CDN::

    freva-rest-docs static /srv/cdn/freva      # copy the files there
    freva-rest-docs openapi docs/reference/openapi.json

Scalar (MIT, ``api-reference.LICENSE``) is vendored gzipped; its version is
:data:`SCALAR_VERSION`. To update it::

    npm pack @scalar/api-reference
    tar xzf scalar-api-reference-*.tgz
    gzip -9 -n -c package/dist/browser/standalone.js \\
        > freva-rest/src/freva_rest/static/api-reference.js.gz
"""

import argparse
import html
import json
import shutil
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any, Dict, List, Optional

__all__ = [
    "ASSETS",
    "HELP_PATH",
    "OPENAPI_PATH",
    "SCALAR_VERSION",
    "SCALAR_CONFIG",
    "STATIC_PATH",
    "Asset",
    "api_reference_page",
    "asset_url",
    "main",
]

SCALAR_VERSION = "1.88.2"
"""The vendored version of ``@scalar/api-reference``."""

SCALAR_CONFIG: Dict[str, Any] = {
    "defaultHttpClient": {"targetKey": "shell", "clientKey": "curl"},
    # Nothing from Scalar's own services: no toolbar (SDKs, deploying),
    # no AI agent, no telemetry, no fonts from their CDN.
    "showDeveloperTools": "never",
    "agent": {"disabled": True},
    "telemetry": False,
    "withDefaultFonts": False,
}
"""Scalar's settings, for freva-rest's page and the docs' page alike."""

HELP_PATH = "/api/freva-nextgen/help"
OPENAPI_PATH = f"{HELP_PATH}/openapi.json"
STATIC_PATH = "/api/freva-nextgen/static"


@dataclass(frozen=True)
class Asset:
    """A static file of the help page."""

    file: str
    """Its name in the package (``freva_rest/static``)."""
    media_type: str
    gzip: bool = False
    """Stored gzipped: served as it is, with ``Content-Encoding: gzip``."""


ASSETS: Dict[str, Asset] = {
    "api-reference.js": Asset("api-reference.js.gz", "text/javascript", gzip=True),
    "logo.png": Asset("logo.png", "image/png"),
}
"""The static files by the generic name they're served under."""


def asset_path(name: str) -> Path:
    """Where the file of an asset is in the installed package."""
    return Path(str(resources.files("freva_rest") / "static" / ASSETS[name].file))


def asset_url(name: str, static_url: str = "") -> str:
    """The URL of an asset: under ``static_url``, or served by freva-rest.

    :param name: A key of :data:`ASSETS`.
    :param static_url: Base URL of another place serving the assets
        (``API_STATIC_URL``); empty: freva-rest's own.
    """
    if name not in ASSETS:
        raise KeyError(f"No such asset: {name}")
    base = static_url.rstrip("/") or STATIC_PATH
    return f"{base}/{name}"


def api_reference_page(
    openapi_url: str = OPENAPI_PATH,
    static_url: str = "",
    title: str = "Freva RestAPI",
) -> str:
    """The HTML of the API reference page."""
    config = json.dumps(
        {
            "url": openapi_url,
            "favicon": asset_url("logo.png", static_url),
            **SCALAR_CONFIG,
        }
    )
    return f"""<!DOCTYPE html>
<html lang="en">
  <head>
    <title>{html.escape(title)}</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <link rel="icon" href="{html.escape(asset_url("logo.png", static_url))}">
    <style>body {{ margin: 0; padding: 0 }}</style>
  </head>
  <body>
    <noscript>The API reference needs JavaScript.</noscript>
    <script id="api-reference" data-configuration="{html.escape(config)}"></script>
    <script src="{html.escape(asset_url("api-reference.js", static_url))}"></script>
  </body>
</html>
"""


def reference_page() -> str:
    """The docs' API reference page: next to openapi.json and the assets."""
    return api_reference_page(openapi_url="openapi.json", static_url=".")


def export_static(target: Path) -> List[Path]:
    """Copy the assets to *target* under their generic names (unzipped)."""
    import gzip

    target.mkdir(parents=True, exist_ok=True)
    written = []
    for name, asset in ASSETS.items():
        destination = target / name
        if asset.gzip:
            with gzip.open(asset_path(name), "rb") as source:
                with destination.open("wb") as out:
                    shutil.copyfileobj(source, out)
        else:
            shutil.copyfile(asset_path(name), destination)
        written.append(destination)
    return written


def main(argv: Optional[List[str]] = None) -> None:
    """``freva-rest-docs``: write the parts of the docs made from the code."""
    parser = argparse.ArgumentParser(
        prog="freva-rest-docs",
        description="Write freva-rest's OpenAPI schema or the static files "
        "of its API reference page.",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    openapi = sub.add_parser("openapi", help="Write the OpenAPI schema (JSON).")
    openapi.add_argument("output", type=Path, help="The file to write.")
    static = sub.add_parser(
        "static", help="Copy the static files, e.g. to a CDN (API_STATIC_URL)."
    )
    static.add_argument("target", type=Path, help="The directory to copy to.")
    reference = sub.add_parser(
        "reference",
        help="Write a standalone API reference: the page, the schema and "
        "the static files (for the docs).",
    )
    reference.add_argument("target", type=Path, help="The directory to write.")
    settings = sub.add_parser(
        "settings", help="Write the settings reference page (Markdown)."
    )
    settings.add_argument("output", type=Path, help="The file to write.")
    llms = sub.add_parser("llms", help="Write llms.txt and llms-full.txt.")
    llms.add_argument("docs", type=Path, help="The docs folder (the pages).")
    llms.add_argument(
        "--root", type=Path, default=Path("."), help="The repository (snippets)."
    )
    args = parser.parse_args(argv)
    if args.command == "openapi":
        from .rest import app

        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(app.openapi(), indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
        print(f"Wrote {args.output}")
    elif args.command == "static":
        for path in export_static(args.target):
            print(f"Wrote {path}")
    elif args.command == "settings":
        from .settingsdoc import write

        print(f"Wrote {write(args.output)}")
    elif args.command == "llms":
        from . import llmsdoc

        for path in llmsdoc.write(args.docs, args.root):
            print(f"Wrote {path}")
    else:
        main(["openapi", str(args.target / "openapi.json")])
        main(["static", str(args.target)])
        page = args.target / "index.html"
        page.write_text(reference_page(), encoding="utf-8")
        print(f"Wrote {page}")


if __name__ == "__main__":  # pragma: no cover
    main()
