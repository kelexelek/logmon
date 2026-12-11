"""Thread-safe unbounded time-series and log store with live SSE fan-out."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import queue
import threading
from typing import Any


def make_series_key(units: str, title: str, path: list[str]) -> str:
    """Create a unique key for a series based on its tree path, title, and units."""
    path_str = "/".join(path)
    return "\x1f".join([units, path_str, title])


def _clean_number(v: int | float) -> int | float:
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, int):
        return v
    f = float(v)
    return int(f) if f.is_integer() else f


@dataclass
class Series:
    key: str
    units: str
    title: str
    plot_type: str = "staircase"  # "staircase" or "point"
    path: list[str] = field(default_factory=list)
    y_top_min: int | float | None = None
    times: list[float] = field(default_factory=list)
    log_indices: list[int | None] = field(default_factory=list)
    metrics: dict[str, list[int | float | None]] = field(default_factory=dict)

    def append_sample(
        self,
        ts: datetime,
        sample_metrics: dict[str, int | float],
        title: str,
        path: list[str],
        log_index: int | None = None,
        y_top_min: int | float | None = None,
    ) -> float:
        self.title = title
        self.path = list(path)
        if y_top_min is not None:
            self.y_top_min = _clean_number(y_top_min)

        epoch_ms = ts.timestamp() * 1000.0
        self.times.append(epoch_ms)
        self.log_indices.append(log_index)
        prior_len = len(self.times) - 1

        for name in sample_metrics:
            if name and name not in self.metrics:
                self.metrics[name] = [None] * prior_len

        for name, values in self.metrics.items():
            if name in sample_metrics and sample_metrics[name] is not None:
                values.append(_clean_number(sample_metrics[name]))
            else:
                values.append(None)

        return epoch_ms

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "units": self.units,
            "title": self.title,
            "plot_type": self.plot_type,
            "path": list(self.path),
            "y_top_min": self.y_top_min,
            "times": list(self.times),
            "log_indices": list(self.log_indices),
            "metrics": {k: list(v) for k, v in self.metrics.items()},
        }


class SampleStore:
    """Thread-safe sample and log repository with Server-Sent Events (SSE) fan-out."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._series_by_key: dict[str, Series] = {}
        self._logs: list[dict[str, Any]] = []
        self._subscribers: set[queue.Queue[dict[str, Any] | None]] = set()
        self._closed = False

    def add_log(self, line: str, timestamp: datetime | None = None) -> int:
        ts_ms = timestamp.timestamp() * 1000.0 if timestamp is not None else None
        with self._lock:
            if self._closed:
                return -1
            idx = len(self._logs)
            self._logs.append({"index": idx, "text": str(line), "ts": ts_ms})
            total = len(self._logs)
            subscribers = list(self._subscribers)

        event = {"_kind": "log_count", "total": total}
        for sub_q in subscribers:
            sub_q.put(event)
        return idx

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
        self._add_sample(
            units=units,
            title=title,
            path=path,
            metrics=metrics,
            timestamp=timestamp,
            plot_type="staircase",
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
        self._add_sample(
            units=units,
            title=title,
            path=path,
            metrics=metrics,
            timestamp=timestamp,
            plot_type="point",
            log_index=log_index,
            y_top_min=y_top_min,
        )

    def _add_sample(
        self,
        units: str,
        title: str,
        path: list[str],
        metrics: dict[str, int | float],
        timestamp: datetime,
        plot_type: str,
        log_index: int | None = None,
        y_top_min: int | float | None = None,
    ) -> None:
        if not units:
            raise ValueError("units must be a non-empty string")
        clean_path = list(path)
        clean_metrics = {
            k: _clean_number(v)
            for k, v in metrics.items()
            if k and v is not None
        }
        clean_y_top_min = _clean_number(y_top_min) if y_top_min is not None else None
        key = make_series_key(units=units, title=title, path=clean_path)

        with self._lock:
            if self._closed:
                return
            resolved_log_idx = log_index
            if resolved_log_idx is None and self._logs:
                resolved_log_idx = len(self._logs) - 1

            entry = self._series_by_key.get(key)
            if entry is None:
                entry = Series(
                    key=key,
                    units=units,
                    title=title,
                    plot_type=plot_type,
                    path=clean_path,
                    y_top_min=clean_y_top_min,
                )
                self._series_by_key[key] = entry
            else:
                entry.plot_type = plot_type

            epoch_ms = entry.append_sample(
                timestamp,
                clean_metrics,
                title=title,
                path=clean_path,
                log_index=resolved_log_idx,
                y_top_min=clean_y_top_min,
            )
            meta = {
                "key": entry.key,
                "units": entry.units,
                "title": entry.title,
                "plot_type": entry.plot_type,
                "path": list(entry.path),
                "y_top_min": entry.y_top_min,
            }
            subscribers = list(self._subscribers)

        event = {
            "_kind": "sample",
            **meta,
            "ts": epoch_ms,
            "log_index": resolved_log_idx,
            "metrics": clean_metrics,
        }
        for sub_q in subscribers:
            sub_q.put(event)

    def get_logs_page(self, offset: int | None = None, limit: int = 500) -> dict[str, Any]:
        limit = max(1, min(limit, 5000))
        with self._lock:
            total = len(self._logs)
            if offset is None:
                start = max(0, total - limit)
            else:
                start = max(0, min(offset, max(0, total - 1))) if total > 0 else 0
            end = min(total, start + limit)
            entries = list(self._logs[start:end])
        return {
            "total": total,
            "offset": start,
            "limit": limit,
            "entries": entries,
        }

    def get_logs_around(
        self,
        index: int | None = None,
        ts_ms: float | None = None,
        before: int = 50,
        after: int = 450,
    ) -> dict[str, Any]:
        window_size = max(1, before + after)
        with self._lock:
            total = len(self._logs)
            if total == 0:
                return {
                    "total": 0,
                    "offset": 0,
                    "limit": window_size,
                    "target_index": None,
                    "entries": [],
                }

            target_idx: int | None = None
            if index is not None and 0 <= index < total:
                target_idx = index
            elif ts_ms is not None:
                best_idx = 0
                best_diff = float("inf")
                for i, entry in enumerate(self._logs):
                    ets = entry["ts"]
                    if ets is not None:
                        diff = abs(ets - ts_ms)
                        if diff < best_diff:
                            best_diff = diff
                            best_idx = i
                target_idx = best_idx
            else:
                target_idx = max(0, total - 1)

            start = max(0, target_idx - before)
            end = min(total, start + window_size)
            entries = list(self._logs[start:end])

        return {
            "total": total,
            "offset": start,
            "limit": window_size,
            "target_index": target_idx,
            "entries": entries,
        }

    def search_logs(
        self,
        query: str,
        match_num: int = 0,
        before: int = 50,
        after: int = 450,
    ) -> dict[str, Any]:
        window_size = max(1, before + after)
        needle = query.lower()
        with self._lock:
            total = len(self._logs)
            if not needle or total == 0:
                return {
                    "query": query,
                    "total": total,
                    "total_matches": 0,
                    "match_num": 0,
                    "target_index": None,
                    "offset": 0,
                    "limit": window_size,
                    "entries": [],
                }

            matches = [i for i, entry in enumerate(self._logs) if needle in entry["text"].lower()]
            total_matches = len(matches)
            if total_matches == 0:
                return {
                    "query": query,
                    "total": total,
                    "total_matches": 0,
                    "match_num": 0,
                    "target_index": None,
                    "offset": 0,
                    "limit": window_size,
                    "entries": [],
                }

            resolved_match_num = match_num % total_matches
            target_idx = matches[resolved_match_num]
            start = max(0, target_idx - before)
            end = min(total, start + window_size)
            entries = list(self._logs[start:end])

        return {
            "query": query,
            "total": total,
            "total_matches": total_matches,
            "match_num": resolved_match_num,
            "target_index": target_idx,
            "offset": start,
            "limit": window_size,
            "entries": entries,
        }

    def _snapshot_unlocked(self) -> dict[str, Any]:
        return {
            "series": {key: s.to_dict() for key, s in self._series_by_key.items()},
            "total_logs": len(self._logs),
        }

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_unlocked()

    def snapshot_and_subscribe(self) -> tuple[dict[str, Any], queue.Queue[dict[str, Any] | None]]:
        sub_q: queue.Queue[dict[str, Any] | None] = queue.Queue()
        with self._lock:
            data = self._snapshot_unlocked()
            if not self._closed:
                self._subscribers.add(sub_q)
            else:
                sub_q.put(None)
        return data, sub_q

    def unsubscribe(self, sub_q: queue.Queue[dict[str, Any] | None]) -> None:
        with self._lock:
            self._subscribers.discard(sub_q)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            subscribers = list(self._subscribers)
            self._subscribers.clear()
        for sub_q in subscribers:
            sub_q.put(None)