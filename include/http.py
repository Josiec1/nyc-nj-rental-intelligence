"""One HTTP session with retries, shared by the API clients."""

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def session(headers: dict | None = None) -> requests.Session:
    """Retry throttling (429) and server errors with increasing waits."""
    retry = Retry(
        total=6,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.headers.update(headers or {})
    return s
