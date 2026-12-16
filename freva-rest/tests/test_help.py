"""The API reference page, its static files and freva-rest-docs."""

import gzip
import json
from pathlib import Path

import pytest

from freva_rest.config import ServerConfig
from freva_rest.help import (
    ASSETS,
    api_reference_page,
    asset_path,
    asset_url,
    main,
)


def test_asset_urls() -> None:
    assert asset_url("logo.png") == "/api/freva-nextgen/static/logo.png"
    assert (
        asset_url("api-reference.js", "https://cdn.example.org/freva/")
        == "https://cdn.example.org/freva/api-reference.js"
    )
    with pytest.raises(KeyError):
        asset_url("other.js")


def test_page() -> None:
    page = api_reference_page(static_url="https://cdn.example.org/freva")
    assert "&quot;showDeveloperTools&quot;: &quot;never&quot;" in page
    assert "&quot;telemetry&quot;: false" in page
    assert '<script src="https://cdn.example.org/freva/api-reference.js">' in page
    assert "&quot;url&quot;: &quot;/api/freva-nextgen/help/openapi.json&quot;" in page
    assert "<title>Freva RestAPI</title>" in page
    assert "<title>A &amp; B</title>" in api_reference_page(title="A & B")


def test_assets_are_packaged() -> None:
    for name, asset in ASSETS.items():
        assert asset_path(name).is_file(), name
    with gzip.open(asset_path("api-reference.js"), "rb") as script:
        assert b"scalar" in script.read(4096).lower()


def test_static_url_setting(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    config = tmp_path / "api_config.toml"
    config.write_text('[restAPI]\nstatic_url = "https://cdn.example.org/x"\n')
    assert ServerConfig(config=config).static_url == "https://cdn.example.org/x"
    assert ServerConfig(config=config, static_url="https://o").static_url == (
        "https://o"
    )


def test_cli(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["static", str(tmp_path / "cdn")])
    assert sorted(p.name for p in (tmp_path / "cdn").iterdir()) == sorted(ASSETS)
    assert (
        b"scalar" in (tmp_path / "cdn" / "api-reference.js").read_bytes()[:4096].lower()
    )
    main(["openapi", str(tmp_path / "ref" / "openapi.json")])
    schema = json.loads((tmp_path / "ref" / "openapi.json").read_text())
    assert schema["openapi"].startswith("3") and schema["paths"]
    main(["reference", str(tmp_path / "docs")])
    page = (tmp_path / "docs" / "index.html").read_text()
    assert '<script src="./api-reference.js">' in page
    assert "&quot;url&quot;: &quot;openapi.json&quot;" in page
    assert (tmp_path / "docs" / "openapi.json").is_file()
    assert "Wrote" in capsys.readouterr().out
