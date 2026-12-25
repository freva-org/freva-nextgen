"""Test the command line interface cli."""

from unittest import mock

import pytest
from typer.testing import CliRunner

from freva_client import __version__
from freva_client.cli import app as cli_app
from freva_client.cli.databrowser_cli import _databrowser_url


class TestMainCli:
    """Tests for the main freva-client CLI entry point."""

    def test_version_flag(self, cli_runner: CliRunner) -> None:
        """Test that the -V flag prints the version and exits cleanly."""
        res = cli_runner.invoke(cli_app, ["-V"])
        assert res.exit_code == 0
        assert res.stdout
        assert __version__ in res.stdout


class TestFlavourAuth:
    """The CLI logs in only for flavours that are not global."""

    @staticmethod
    def _flavours(url: str, timeout: int = 30) -> mock.Mock:
        assert url == "https://freva.example.org/api/freva-nextgen/databrowser/flavours"
        response = mock.Mock()
        response.json.return_value = {"flavours": [{"flavour_name": "waterpark"}]}
        return response

    def test_databrowser_url(self) -> None:
        """--host is turned into the databrowser API URL."""
        assert (
            _databrowser_url("https://freva.example.org")
            == "https://freva.example.org/api/freva-nextgen/databrowser"
        )

    def test_databrowser_url_without_host(self) -> None:
        """Without a host and without a config there is no URL to ask."""
        with mock.patch(
            "freva_client.cli.databrowser_cli.Config", side_effect=ValueError
        ):
            assert _databrowser_url(None) is None

    @pytest.mark.parametrize(
        ("flavour", "login"), [("waterpark", False), ("mine", True)]
    )
    def test_global_custom_flavour_needs_no_login(
        self, cli_runner: CliRunner, flavour: str, login: bool
    ) -> None:
        """A global custom flavour is searched anonymously, a personal one not."""
        cli = "freva_client.cli.databrowser_cli"
        with (
            mock.patch("freva_client.utils.requests.get", side_effect=self._flavours),
            mock.patch(f"{cli}.authenticate") as auth,
            mock.patch(
                f"{cli}.databrowser.metadata_search", return_value=mock.MagicMock()
            ),
        ):
            res = cli_runner.invoke(
                cli_app,
                [
                    "databrowser",
                    "metadata-search",
                    "--host",
                    "https://freva.example.org",
                    "--flavour",
                    flavour,
                    "--json",
                ],
            )
        assert res.exit_code == 0, res.output
        assert auth.called is login
