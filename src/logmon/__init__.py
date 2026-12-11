"""Live HTTP server for monitoring logs and plotting events of interest."""

from __future__ import annotations

from datetime import datetime
import socket
import threading
from types import TracebackType
import webbrowser

from .server import LogMonHTTPServer
from .store import SampleStore, Series

__all__ = ["LogMon", "SampleStore", "Series"]


def _resolve_reachable_host(bound_host: str) -> str:
    if bound_host not in ("0.0.0.0", "::", ""):
        return bound_host
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("8.8.8.8", 80))
            return str(sock.getsockname()[0])
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"


class LogMon:
    """Always-on HTTP web server for monitoring live logs and plotting events of interest."""

    def __init__(self, host: str = "0.0.0.0", port: int = 8080, open_browser: bool = True) -> None:
        self.store = SampleStore()
        self._closed = threading.Event()
        self._httpd = LogMonHTTPServer((host, port), self.store)

        bound_host, bound_port = self._httpd.server_address[:2]
        self.host = str(bound_host)
        self.port = int(bound_port)

        self._server_thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="LogMonHTTP",
            daemon=True,
        )
        self._server_thread.start()

        if open_browser:
            self.open_browser()

    def __enter__(self) -> LogMon:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    @property
    def url(self) -> str:
        """Local loopback URL suitable for opening on the same machine."""
        display_host = "127.0.0.1" if self.host in ("0.0.0.0", "::", "") else self.host
        return f"http://{display_host}:{self.port}"

    @property
    def remote_url(self) -> str:
        """LAN-reachable URL suitable for viewing from another machine."""
        return f"http://{_resolve_reachable_host(self.host)}:{self.port}"

    def open_browser(self) -> None:
        """Open the LogMon web UI in the default local browser."""
        webbrowser.open(self.remote_url)

    def add_log(self, line: str, timestamp: datetime | None = None) -> int:
        """Append a raw log line and return its 0-based index."""
        if self._closed.is_set():
            return -1
        return self.store.add_log(line, timestamp=timestamp)

    def add_staircase_sample(
        self,
        units: str,
        title: str,
        path: list[str],
        metrics: dict[str, int | float],
        timestamp: datetime,
        log_index: int | None = None,
        y_top_min: int | float | None = None,
    ) -> None:
        """Record a sample-and-hold event series update."""
        if self._closed.is_set():
            return
        self.store.add_staircase_sample(
            units,
            title,
            path,
            metrics,
            timestamp,
            log_index=log_index,
            y_top_min=y_top_min,
        )

    def add_point_sample(
        self,
        units: str,
        title: str,
        path: list[str],
        metrics: dict[str, int | float],
        timestamp: datetime,
        log_index: int | None = None,
        y_top_min: int | float | None = None,
    ) -> None:
        """Record an instantaneous point event drawn as a vertical stem from 0 to its value."""
        if self._closed.is_set():
            return
        self.store.add_point_sample(
            units,
            title,
            path,
            metrics,
            timestamp,
            log_index=log_index,
            y_top_min=y_top_min,
        )

    def run(self) -> None:
        """Block until close() is called or Ctrl+C is pressed."""
        try:
            while not self._closed.wait(timeout=0.5):
                pass
        except KeyboardInterrupt:
            pass
        finally:
            self.close()

    def close(self) -> None:
        """Stop the HTTP server and close active SSE streams."""
        if self._closed.is_set():
            return
        self._closed.set()
        self.store.close()
        self._httpd.shutdown()
        self._httpd.server_close()