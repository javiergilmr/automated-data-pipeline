"""Simulated loyalty REST API (cursor pagination, optional transient failures) and its client."""

from __future__ import annotations

import json
import random
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PATH = "/v1/loyalty-events"


def make_server(feed: Path, port: int = 0, failure_rate: float = 0.0) -> ThreadingHTTPServer:
    chaos = random.Random(7)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            url = urlparse(self.path)
            if url.path != PATH:
                return self._send(404, {"error": "not found"})
            if chaos.random() < failure_rate:
                return self._send(503, {"error": "temporarily unavailable"})
            try:
                query = parse_qs(url.query)
                cursor = max(0, int(query.get("cursor", ["0"])[0]))
                limit = min(5000, max(1, int(query.get("limit", ["1000"])[0])))
            except ValueError:
                return self._send(400, {"error": "cursor and limit must be integers"})
            lines = feed.read_text(encoding="utf-8").splitlines() if feed.exists() else []
            page = [json.loads(line) for line in lines[cursor:cursor + limit]]
            self._send(200, {"data": page, "next_cursor": cursor + len(page),
                             "has_more": cursor + len(page) < len(lines)})

        def _send(self, status: int, body: dict) -> None:
            payload = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


@contextmanager
def local_api(feed: Path, failure_rate: float = 0.0) -> Iterator[str]:
    """Run the API on a free local port for the duration of the block."""
    server = make_server(feed, failure_rate=failure_rate)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        server.server_close()


def fetch_page(base_url: str, cursor: int, limit: int = 2000, attempts: int = 6) -> dict:
    url = f"{base_url}{PATH}?cursor={cursor}&limit={limit}"
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if error.code < 500 or attempt == attempts:
                raise
        except urllib.error.URLError:
            if attempt == attempts:
                raise
        time.sleep(min(2.0, 0.05 * 2**attempt))
    raise ValueError("attempts must be at least 1")
