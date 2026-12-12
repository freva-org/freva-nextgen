"""Tests for filesystem-level access control on data portal endpoints.

These tests verify that the REST API correctly enforces read permissions.
Permission denial is mocked at the ``check_read_permission`` level (above
the Redis cache) so that cached results from earlier tests do not
interfere.
"""

from typing import Dict, List
from unittest.mock import AsyncMock, patch

import pytest
import requests

pytestmark = [pytest.mark.portal_endpoints, pytest.mark.rest]


class TestGuestAccess:
    """Tests for guest user (no system username) access control."""

    _files = []

    def files(self, test_server: str) -> List[str]:
        if not self._files:
            files = requests.get(
                f"{test_server}/databrowser/data-search/freva/file",
                params={"dataset": "agg"},
                timeout=10,
            ).text.splitlines()
            assert files
            self._files += files
        return self._files

    def test_guest_denied_non_world_readable(
        self, test_server: str, auth: Dict[str, str]
    ) -> None:
        """A guest user cannot access non-world-readable data."""

        with patch(
            "freva_rest.freva_data_portal.utils.Cache.get",
            new=AsyncMock(return_value=b"0"),
        ):
            res = requests.post(
                f"{test_server}/data-portal/zarr/convert",
                json={"path": self.files(test_server)[0]},
                headers={"Authorization": f"Bearer {auth['access_token']}"},
                timeout=10,
            )
        assert res.status_code == 403

    def test_guest_allowed_world_readable(
        self, test_server: str, auth: Dict[str, str]
    ) -> None:
        """A guest user can access non-world-readable data."""

        with patch(
            "freva_rest.freva_data_portal.utils.Cache.get",
            new=AsyncMock(return_value=b"1"),
        ):
            res = requests.post(
                f"{test_server}/data-portal/zarr/convert",
                json={"path": self.files(test_server)[0]},
                headers={"Authorization": f"Bearer {auth['access_token']}"},
                timeout=10,
            )
        assert res.status_code == 200

    def test_broker_timeout(self, test_server: str, auth: Dict[str, str]) -> None:
        """Test broker timeout."""
        with patch(
            "freva_rest.freva_data_portal.utils.Cache.publish",
            new=AsyncMock(return_value=None),
        ):
            with patch(
                "freva_rest.freva_data_portal.utils.Cache.get",
                new=AsyncMock(return_value=None),
            ):
                with patch(
                    "freva_rest.freva_data_portal.utils.Cache.blpop",
                    new=AsyncMock(return_value=None),
                ):
                    res = requests.post(
                        f"{test_server}/data-portal/zarr/convert",
                        json={"path": self.files(test_server)[-1]},
                        headers={"Authorization": f"Bearer {auth['access_token']}"},
                        timeout=10,
                    )
                assert res.status_code == 503
