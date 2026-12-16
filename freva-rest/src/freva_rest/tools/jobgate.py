"""A client of jobgate's API v1, as the caller ``freva``.

Every request carries freva-rest's caller token; token creation carries
the user's identity-provider token, everything else the user's gateway
token. jobgate's answers are passed on as plain dicts (its schema is
documented at ``<jobgate>/api/docs``); failures become :class:`JobgateError`
with jobgate's own ``detail``.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, cast

import httpx

CALLER_HEADER = "Jobgate-Caller-Token"
TIMEOUT = 30.0


class JobgateError(RuntimeError):
    """jobgate refused or failed a request, or couldn't be reached."""

    def __init__(self, status: int, detail: str) -> None:
        self.status = status
        self.detail = detail
        super().__init__(f"jobgate: {status}: {detail}")


@dataclass(frozen=True)
class Jobgate:
    """Where jobgate is, and freva-rest's caller token there."""

    url: str
    caller_token: str
    transport: Optional[httpx.AsyncBaseTransport] = None
    """For tests."""

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.url,
            headers={CALLER_HEADER: self.caller_token},
            timeout=TIMEOUT,
            transport=self.transport,
        )

    async def _call(
        self,
        method: str,
        path: str,
        bearer: str,
        json: Optional[Mapping[str, Any]] = None,
        params: Optional[Mapping[str, Any]] = None,
    ) -> Any:
        try:
            async with self._client() as client:
                response = await client.request(
                    method,
                    path,
                    json=json,
                    params=params,
                    headers={"Authorization": f"Bearer {bearer}"},
                )
        except httpx.HTTPError as error:
            raise JobgateError(502, f"not reachable: {error}") from None
        if response.status_code >= 400:
            try:
                detail = str(response.json().get("detail", response.text))
            except ValueError:
                detail = response.text
            raise JobgateError(response.status_code, detail)
        return response.json() if response.content else None

    async def new_token(
        self, idp_token: str, expires_at: Optional[datetime], label: str
    ) -> Dict[str, Any]:
        """A gateway token for the user of ``idp_token``; ``token`` is in it once."""
        body: Dict[str, Any] = {"label": label}
        if expires_at is not None:
            body["expires_at"] = expires_at.isoformat()
        return cast(
            Dict[str, Any], await self._call("POST", "/api/v1/tokens", idp_token, body)
        )

    async def revoke_token(self, token: str, token_id: str) -> None:
        """Revoke a gateway token (with itself)."""
        await self._call("DELETE", f"/api/v1/tokens/{token_id}", token)

    async def submit(
        self,
        token: str,
        program: str,
        args: Sequence[str],
        environment: Mapping[str, str],
        name: str,
        resources: Mapping[str, Any],
    ) -> Dict[str, Any]:
        """Submit a job; its state (``id``, ``status``, ...)."""
        body: Dict[str, Any] = {
            "program": program,
            "args": list(args),
            "environment": dict(environment),
            "name": name,
            **{k: v for k, v in resources.items() if v is not None},
        }
        return cast(
            Dict[str, Any], await self._call("POST", "/api/v1/jobs", token, body)
        )

    async def job(self, token: str, job_id: str) -> Dict[str, Any]:
        """A job's state."""
        return cast(
            Dict[str, Any], await self._call("GET", f"/api/v1/jobs/{job_id}", token)
        )

    async def jobs(self, token: str, limit: int = 1000) -> List[Dict[str, Any]]:
        """The user's jobs through freva, newest first."""
        return cast(
            List[Dict[str, Any]],
            await self._call("GET", "/api/v1/jobs", token, params={"limit": limit}),
        )

    async def cancel(self, token: str, job_id: str) -> Dict[str, Any]:
        """Cancel a job; its state right after."""
        return cast(
            Dict[str, Any], await self._call("DELETE", f"/api/v1/jobs/{job_id}", token)
        )
