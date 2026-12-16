"""The docs for AI agents: ``llms.txt``, ``llms-full.txt`` and the skill.

``llms.txt`` (the llmstxt.org convention) is a short index of the docs
with absolute links; ``llms-full.txt`` is the guide in one file: the pages
that matter, their snippets filled in and their links made absolute. Both
are built from the docs pages before every docs build
(``freva-rest-docs llms <docs>``), so they can't drift from them.

The agent skill, ``skills/freva/SKILL.md``, is written by hand; the docs
build copies it into the site, at ``<docs>/skills/freva/SKILL.md``.
"""

import re
from pathlib import Path, PurePosixPath
from typing import List, Tuple

DOCS = "https://freva-nextgen.readthedocs.io/en/latest/"
"""The docs site."""
SKILL = PurePosixPath("skills/freva/SKILL.md")

FULL_PAGES: Tuple[str, ...] = (
    "index.md",
    "auth/index.md",
    "auth/client.md",
    "databrowser/index.md",
    "databrowser/cli.md",
    "zarr-utils/index.md",
    "zarr-utils/cli.md",
    "tools/index.md",
    "tools/writing.md",
    "tools/cli.md",
    "rest-api/index.md",
    "rest-api/auth.md",
    "rest-api/databrowser.md",
    "rest-api/userdata.md",
    "rest-api/zarr.md",
    "rest-api/tools.md",
    "tools/admin.md",
)
"""Pages in ``llms-full.txt``, in order: users, developers, admins."""

INDEX: Tuple[Tuple[str, Tuple[Tuple[str, str, str], ...]], ...] = (
    (
        "Using freva (Python and the command line)",
        (
            (
                "Logging in and API tokens",
                "auth/client.md",
                "freva-client auth, FREVA_TOKEN",
            ),
            ("Searching for data", "databrowser/cli.md", "freva-client databrowser"),
            (
                "Searching from Python",
                "databrowser/python.md",
                "freva_client.databrowser",
            ),
            ("Streaming data as Zarr", "zarr-utils/index.md", "remote access to files"),
            (
                "Analysis tools",
                "tools/index.md",
                "running tools as HPC jobs, the history",
            ),
            (
                "Writing a tool",
                "tools/writing.md",
                "freva-tool.toml, the job input, results",
            ),
            ("Tools on the command line", "tools/cli.md", "freva-client tool"),
            ("Tools from Python", "tools/python.md", "freva_client.tools"),
        ),
    ),
    (
        "The REST API (web apps, services)",
        (
            (
                "Authentication",
                "rest-api/auth.md",
                "logins, API and service tokens, scopes",
            ),
            (
                "Databrowser",
                "rest-api/databrowser.md",
                "searches, intake and STAC catalogues",
            ),
            ("User data", "rest-api/userdata.md", "adding one's own data"),
            ("Zarr streams", "rest-api/zarr.md", "files as Zarr over HTTP"),
            ("Tools", "rest-api/tools.md", "catalogue, runs, output, the job protocol"),
            ("API reference", "reference/index.html", "every endpoint and field"),
            ("OpenAPI schema", "reference/openapi.json", "the same, as JSON"),
        ),
    ),
    (
        "Running freva-rest (admins)",
        (
            ("Running tools", "tools/admin.md", "jobgate, keys, registering tools"),
            ("Settings reference", "admin/settings.md", "every setting"),
        ),
    ),
)

SUMMARY = (
    "Freva, the free evaluation system: search climate data (the "
    "databrowser), stream it as Zarr, and run analysis tools as HPC jobs, "
    "through freva-rest's REST API or the freva-client Python library and "
    "command line."
)

_LINK = re.compile(r"\]\((?!https?://|mailto:|#)([^)\s]+)\)")
_SNIPPET = re.compile(r'^--8<-- "([^"]+)"$', re.M)
_AUTODOC = re.compile(r"^::: ([\w.]+)\n(?:    .*\n)*", re.M)


def page_url(page: str) -> str:
    """The docs site's URL of ``page`` (``tools/cli.md``, ...)."""
    path = PurePosixPath(page)
    if path.suffix != ".md":
        return f"{DOCS}{path}"
    if path.name == "index.md":
        parent = str(path.parent)
        return DOCS if parent == "." else f"{DOCS}{parent}/"
    return f"{DOCS}{path.with_suffix('')}/"


def absolute_links(text: str, page: str) -> str:
    """``text`` of ``page`` with its relative links made absolute."""
    base = PurePosixPath(page).parent

    def resolve(match: "re.Match[str]") -> str:
        target, _, anchor = match.group(1).partition("#")
        parts: List[str] = []
        for part in (base / target).parts:
            if part == "..":
                if parts:
                    parts.pop()
            elif part != ".":
                parts.append(part)
        url = page_url("/".join(parts))
        return f"]({url}{'#' + anchor if anchor else ''})"

    return _LINK.sub(resolve, text)


def expand(text: str, page: str, root: Path) -> str:
    """Snippets filled in (from ``root``), Python references as links."""
    text = _SNIPPET.sub(
        lambda m: (
            (root / m.group(1)).read_text(encoding="utf-8").rstrip()
            if (root / m.group(1)).is_file()
            else m.group(0)
        ),
        text,
    )
    return _AUTODOC.sub(
        lambda m: f"(The reference of `{m.group(1)}`: {page_url(page)})\n", text
    )


def llms_index() -> str:
    """``llms.txt``."""
    lines = [
        "# Freva",
        "",
        f"> {SUMMARY}",
        "",
        "Every request needs a login or a token: `freva-client auth` logs in; "
        "API tokens (`frvt_...`, `FREVA_TOKEN`) are for scripts and batch jobs. "
        "A running freva-rest serves its API reference at "
        "`/api/freva-nextgen/help`.",
        "",
        f"- [The whole guide in one file]({DOCS}llms-full.txt)",
        f"- [Agent skill]({DOCS}{SKILL}): how an agent uses freva, as a SKILL.md",
        "",
    ]
    for title, entries in INDEX:
        lines += [f"## {title}", ""]
        lines += [
            f"- [{name}]({page_url(page)}): {what}" for name, page, what in entries
        ]
        lines.append("")
    lines += [
        "## Optional",
        "",
        f"- [What's new]({page_url('whatsnew.md')})",
        "- [Source](https://github.com/freva-org/freva-nextgen)",
    ]
    return "\n".join(lines) + "\n"


def llms_full(docs: Path, root: Path) -> str:
    """``llms-full.txt``, from the pages in ``docs`` (snippets from ``root``)."""
    lines = [
        "# Freva: the whole guide",
        "",
        f"<!-- Built from the docs at {DOCS} by `freva-rest-docs llms`. -->",
        "",
        f"> {SUMMARY}",
        "",
    ]
    for page in FULL_PAGES:
        text = (docs / page).read_text(encoding="utf-8").strip()
        lines += [
            "---",
            "",
            f"Source: {page_url(page)}",
            "",
            absolute_links(expand(text, page, root), page),
            "",
        ]
    return "\n".join(lines).rstrip() + "\n"


def write(docs: Path, root: Path) -> List[Path]:
    """Write ``llms.txt`` and ``llms-full.txt`` into ``docs``."""
    written = [docs / "llms.txt", docs / "llms-full.txt"]
    written[0].write_text(llms_index(), encoding="utf-8")
    written[1].write_text(llms_full(docs, root), encoding="utf-8")
    return written
