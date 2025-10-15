"""Simple asynchronous client used to query the Open Brewery DB API."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, AsyncGenerator, Dict, List, Optional

import aiohttp

from ..config.settings import APISettings

LOGGER = logging.getLogger(__name__)


@dataclass
class APIResponse:
    """Canonical representation of a response returned by the API."""

    data: List[Dict[str, Any]]
    status_code: int
    headers: Dict[str, str]
    requested_page: int
    timestamp: datetime


class BreweryAPIClient:
    """Lightweight aiohttp based client with conservative retry logic."""

    def __init__(self, config: APISettings):
        self._config = config
        self._session: Optional[aiohttp.ClientSession] = None

    async def __aenter__(self) -> "BreweryAPIClient":
        timeout = aiohttp.ClientTimeout(total=self._config.timeout)
        self._session = aiohttp.ClientSession(timeout=timeout)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:  # noqa: D401 - default signature
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def health_check(self) -> bool:
        """Perform a tiny request to verify if the service is reachable."""

        try:
            response = await self.fetch_page(page=1, per_page=1)
            return response.status_code == 200
        except Exception as exc:  # pragma: no cover - defensive
            LOGGER.warning("health check failed: %s", exc)
            return False

    async def fetch_page(self, *, page: int, per_page: Optional[int] = None, **filters: Any) -> APIResponse:
        """Fetch a single page handling retries in a straightforward manner."""

        if self._session is None:
            raise RuntimeError("Client session not initialised. Use 'async with'.")

        params: Dict[str, Any] = {"page": page, "per_page": per_page or self._config.page_size}
        params.update({key: value for key, value in filters.items() if value is not None})

        for attempt in range(1, self._config.max_retries + 1):
            try:
                async with self._session.get(self._config.base_url, params=params) as response:
                    payload = await response.json()
                    if isinstance(payload, dict):
                        data: List[Dict[str, Any]] = [payload]
                    else:
                        data = list(payload)

                    LOGGER.debug("fetched page %s with %s records", page, len(data))
                    return APIResponse(
                        data=data,
                        status_code=response.status,
                        headers=dict(response.headers),
                        requested_page=page,
                        timestamp=datetime.now(timezone.utc),
                    )
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if attempt == self._config.max_retries:
                    LOGGER.error("request for page %s failed after %s attempts", page, attempt)
                    raise
                sleep_for = self._config.retry_interval * attempt
                LOGGER.debug("request failed (%s), retrying in %.1fs", exc, sleep_for)
                await asyncio.sleep(sleep_for)

        raise RuntimeError("unreachable code")  # pragma: no cover - defensive

    async def iter_pages(self, **filters: Any) -> AsyncGenerator[APIResponse, None]:
        """Yield API responses until the service stops returning results."""

        page = 1
        while True:
            response = await self.fetch_page(page=page, **filters)
            if not response.data:
                break
            yield response
            if len(response.data) < (filters.get("per_page") or self._config.page_size):
                break
            page += 1