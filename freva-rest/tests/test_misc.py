"""Miscellaneous tests."""

from urllib.parse import urlparse

import requests


def test_help_page(test_server: str) -> None:
    """The API reference page and its static files."""
    res = requests.get(f"{test_server}/help")
    assert res.ok and "/api/freva-nextgen/static/api-reference.js" in res.text
    assert "/api/freva-nextgen/help/openapi.json" in res.text
    script = requests.get(f"{test_server}/static/api-reference.js")
    assert script.ok and script.headers["content-type"].startswith("text/javascript")
    assert script.headers["content-encoding"] == "gzip"
    assert "scalar" in script.text[:2000].lower()  # requests unzips it
    logo = requests.get(f"{test_server}/static/logo.png")
    assert logo.ok and logo.content.startswith(b"\x89PNG")
    assert requests.get(f"{test_server}/static/other.js").status_code == 404
    assert requests.get(f"{test_server}/help/openapi.json").json()["info"]["title"]


def test_health(test_server: str) -> None:
    """Test if the health check works."""
    res = requests.get(f"{test_server}/ping")
    assert res.status_code == 200
    assert res.json() == {"ping": "pong"}


def test_favicon(test_server: str) -> None:
    """Test if the favicon works."""
    parsed_url = urlparse(test_server)

    res = requests.get(f"{parsed_url.scheme}://{parsed_url.netloc}/favicon.ico")
    assert res.ok is True
