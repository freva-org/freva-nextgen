"""The docs for AI agents: llms.txt, llms-full.txt and the freva skill."""

import re
from pathlib import Path
from typing import Optional

import pytest

from freva_rest.help import main
from freva_rest.llmsdoc import (
    DOCS,
    FULL_PAGES,
    absolute_links,
    expand,
    llms_full,
    llms_index,
    page_url,
)

ROOT = Path(__file__).parents[2]
DOCS_DIR = ROOT / "docs"
SKILL = ROOT / "skills" / "freva" / "SKILL.md"
GENERATED = ("reference/", "admin/settings.md")


@pytest.mark.parametrize(
    ("page", "url"),
    [
        ("index.md", DOCS),
        ("tools/index.md", f"{DOCS}tools/"),
        ("tools/cli.md", f"{DOCS}tools/cli/"),
        ("reference/openapi.json", f"{DOCS}reference/openapi.json"),
    ],
)
def test_page_url(page: str, url: str) -> None:
    assert page_url(page) == url


def test_absolute_links() -> None:
    text = (
        "[a](writing.md#results) [b](../auth/client.md) [c](https://x.org) [d](#here)"
    )
    assert absolute_links(text, "tools/index.md") == (
        f"[a]({DOCS}tools/writing/#results) [b]({DOCS}auth/client/) "
        "[c](https://x.org) [d](#here)"
    )


def test_expand(tmp_path: Path) -> None:
    (tmp_path / "help.txt").write_text("Usage: x\n")
    text = (
        '--8<-- "help.txt"\n--8<-- "missing.txt"\n'
        "::: freva_client.tools\n    options:\n      x: 1\nafter\n"
    )
    assert expand(text, "tools/python.md", tmp_path) == (
        'Usage: x\n--8<-- "missing.txt"\n'
        f"(The reference of `freva_client.tools`: {DOCS}tools/python/)\nafter\n"
    )


def _doc_of(url: str) -> Optional[Path]:
    """The page a docs URL is built from (None: not the docs, or generated)."""
    if not url.startswith(DOCS):
        return None
    path = url.removeprefix(DOCS).split("#")[0]
    if not path:
        return DOCS_DIR / "index.md"
    if path.startswith(GENERATED) or path in ("llms-full.txt", "skills/freva/SKILL.md"):
        return None
    if path.endswith("/"):
        for candidate in (f"{path[:-1]}.md", f"{path}index.md"):
            if (DOCS_DIR / candidate).is_file():
                return DOCS_DIR / candidate
        return DOCS_DIR / f"{path[:-1]}.md"
    return DOCS_DIR / path


@pytest.mark.parametrize(
    "text", [llms_index(), SKILL.read_text()], ids=["llms", "skill"]
)
def test_links_point_at_pages(text: str) -> None:
    for url in re.findall(r"https://freva-nextgen\.readthedocs\.io/[^\s)`]*", text):
        page = _doc_of(url)
        assert page is None or page.is_file(), url


def test_full_and_main(tmp_path: Path) -> None:
    docs = tmp_path / "docs"
    for page in FULL_PAGES:
        target = docs / page
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text((DOCS_DIR / page).read_text())
    full = llms_full(docs, ROOT)
    assert full.count("\nSource: ") == len(FULL_PAGES)
    assert "](../" not in full
    main(["llms", str(docs), "--root", str(ROOT)])
    assert (docs / "llms.txt").read_text() == llms_index()
    assert (docs / "llms-full.txt").read_text() == full


def test_skill_frontmatter() -> None:
    head = SKILL.read_text().split("---")[1]
    assert re.search(r"^name: freva$", head, re.M)
    assert re.search(r"^description: .{40,1024}$", head, re.M)
