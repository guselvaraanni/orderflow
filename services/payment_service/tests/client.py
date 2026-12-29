from functools import partial

import httpx
from anyio.from_thread import BlockingPortal


class ApiClient:
    """Synchronous wrapper around an HTTPX client calling the app in-process."""

    def __init__(self, http: httpx.AsyncClient, portal: BlockingPortal) -> None:
        self._http = http
        self._portal = portal

    def get(self, url: str, **kwargs) -> httpx.Response:
        return self._portal.call(partial(self._http.get, url, **kwargs))

    def post(self, url: str, **kwargs) -> httpx.Response:
        return self._portal.call(partial(self._http.post, url, **kwargs))
