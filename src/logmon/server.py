"""HTTP + Server-Sent Events (SSE) web server for LogMon."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import queue
from typing import Any
from urllib.parse import parse_qs, urlparse

from .store import SampleStore

_INDEX_HTML_PATH = Path(__file__).with_name("index.html")


class LogMonHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], store: SampleStore) -> None:
        super().__init__(server_address, _LogMonRequestHandler)
        self.store = store
        self.html_bytes = _INDEX_HTML_PATH.read_bytes()


def _parse_int(qs: dict[str, list[str]], name: str, default: int | None = None) -> int | None:
    vals = qs.get(name)
    if not vals:
        return default
    try:
        return int(vals[0])
    except ValueError:
        return default


def _parse_float(qs: dict[str, list[str]], name: str, default: float | None = None) -> float | None:
    vals = qs.get(name)
    if not vals:
        return default
    try:
        return float(vals[0])
    except ValueError:
        return default


class _LogMonRequestHandler(BaseHTTPRequestHandler):
    server: LogMonHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        pass

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self._serve_html()
        elif path == "/api/snapshot":
            self._send_json(self.server.store.snapshot())
        elif path == "/api/stream":
            self._serve_sse_stream()
        elif path == "/api/logs":
            offset = _parse_int(qs, "offset", None)
            limit = _parse_int(qs, "limit", 500) or 500
            self._send_json(self.server.store.get_logs_page(offset=offset, limit=limit))
        elif path == "/api/logs/around":
            index = _parse_int(qs, "index", None)
            ts_ms = _parse_float(qs, "ts", None)
            before = _parse_int(qs, "before", 50)
            after = _parse_int(qs, "after", 450)
            self._send_json(
                self.server.store.get_logs_around(
                    index=index,
                    ts_ms=ts_ms,
                    before=50 if before is None else before,
                    after=450 if after is None else after,
                )
            )
        elif path == "/api/logs/search":
            q = (qs.get("q") or [""])[0]
            match_num = _parse_int(qs, "match_num", 0) or 0
            before = _parse_int(qs, "before", 50)
            after = _parse_int(qs, "after", 450)
            self._send_json(
                self.server.store.search_logs(
                    query=q,
                    match_num=match_num,
                    before=50 if before is None else before,
                    after=450 if after is None else after,
                )
            )
        else:
            self.send_error(HTTPStatus.NOT_FOUND, "Not Found")

    def _serve_html(self) -> None:
        body = self.server.html_bytes
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, data: dict[str, Any]) -> None:
        payload = json.dumps(data).encode("utf-8")
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(payload)

    def _serve_sse_stream(self) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()

        snapshot_data, sub_q = self.server.store.snapshot_and_subscribe()
        try:
            init_msg = f"event: snapshot\ndata: {json.dumps(snapshot_data)}\n\n"
            self.wfile.write(init_msg.encode("utf-8"))
            self.wfile.flush()

            while True:
                try:
                    event = sub_q.get(timeout=15.0)
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
                    continue

                if event is None:
                    break

                batch = [event]
                while len(batch) < 250:
                    try:
                        nxt = sub_q.get_nowait()
                    except queue.Empty:
                        break
                    if nxt is None:
                        batch.append(None)  # type: ignore[arg-type]
                        break
                    batch.append(nxt)

                sample_batch: list[dict[str, Any]] = []
                latest_log_total: int | None = None
                should_stop = False

                for item in batch:
                    if item is None:
                        should_stop = True
                        break
                    if item.get("_kind") == "log_count":
                        latest_log_total = int(item["total"])
                    else:
                        sample_batch.append(item)

                if sample_batch:
                    msg = f"event: samples\ndata: {json.dumps(sample_batch)}\n\n"
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()

                if latest_log_total is not None:
                    msg = f"event: log_count\ndata: {json.dumps({'total': latest_log_total})}\n\n"
                    self.wfile.write(msg.encode("utf-8"))
                    self.wfile.flush()

                if should_stop:
                    break
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            self.server.store.unsubscribe(sub_q)