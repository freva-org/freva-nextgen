"""Write the docs' generated files (not in git), before every build.

- docs/snippets/cli/<name>.txt: the help of each freva-client command a
  page shows, found by its ``--8<-- "docs/snippets/cli/<name>.txt"`` line
  and the ``$ freva-client ...`` line before it.
- docs/reference/: the API reference, as freva-rest serves it, with the
  OpenAPI schema and the page's files (``freva-rest-docs reference``).
- docs/admin/settings.md: every setting (``freva-rest-docs settings``).
- docs/llms.txt and docs/llms-full.txt, for AI agents (``freva-rest-docs
  llms``), after the snippets they include. The build copies the agent
  skill, skills/freva/SKILL.md, into the site.

Run from the repository's root: ``python dev-env/docs.py``.
"""

import os
import re
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Dict, List

DOCS = Path("docs")
SNIPPET = re.compile(
    r"^\$ (?P<command>freva-client[^\n]*)\n"
    r'--8<-- "docs/snippets/cli/(?P<name>[\w.-]+)\.txt"',
    re.M,
)


def cli_snippets() -> Dict[str, List[str]]:
    """The commands whose help the pages show, by snippet name."""
    found: Dict[str, List[str]] = {}
    for page in sorted(DOCS.rglob("*.md")):
        for match in SNIPPET.finditer(page.read_text(encoding="utf-8")):
            found[match["name"]] = shlex.split(match["command"])
    return found


def write_cli_help() -> None:
    env = {
        **os.environ,
        "TYPER_USE_RICH": "0",
        "FREVA_NO_RICH_PANELS": "1",
        "NO_COLOR": "1",
        "TERM": "dumb",
        "COLUMNS": "88",
    }
    target = DOCS / "snippets" / "cli"
    target.mkdir(parents=True, exist_ok=True)
    for name, command in cli_snippets().items():
        result = subprocess.run(
            command, check=True, capture_output=True, text=True, env=env
        )
        text = "\n".join(line.rstrip() for line in result.stdout.splitlines())
        (target / f"{name}.txt").write_text(text.strip() + "\n", encoding="utf-8")
        print(f"Wrote {target / name}.txt")


def freva_rest_docs(*args: str) -> None:
    subprocess.run([sys.executable, "-m", "freva_rest.help", *args], check=True)


if __name__ == "__main__":
    write_cli_help()
    freva_rest_docs("reference", str(DOCS / "reference"))
    freva_rest_docs("settings", str(DOCS / "admin" / "settings.md"))
    freva_rest_docs("llms", str(DOCS))
