"""Demo script for LogMon: streams live log lines and plots events of interest."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys
import time

# Allow running `python3 examples/demo.py` directly from a repo checkout
_SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if _SRC_DIR.is_dir() and str(_SRC_DIR) not in sys.path:
    sys.path.insert(0, str(_SRC_DIR))

from logmon import LogMon


def main() -> None:
    with LogMon(port=8080, open_browser=True) as mon:
        print(f"LogMon running at {mon.url} (LAN: {mon.remote_url}) — press Ctrl+C to stop.")

        heap_used = 1024
        for step in range(1, 26):
            now = datetime.now(timezone.utc)
            heap_used = max(256, heap_used + (step * 128 if step % 5 != 0 else -384))
            log_idx = mon.add_log(
                f"[INFO    ] demo.py:{40 + step:<4} Step {step} heap={heap_used}",
                timestamp=now,
            )
            mon.add_staircase_sample(
                units="bytes",
                title="Heap Usage",
                path=["Memory", "Heap"],
                metrics={"used": heap_used, "reserved": heap_used + 512},
                timestamp=now,
                log_index=log_idx,
            )
            if step % 4 == 0:
                mon.add_point_sample(
                    units="ms",
                    title="GC Pause",
                    path=["Runtime", "GC"],
                    metrics={"pause_ms": step * 3},
                    timestamp=now,
                    log_index=log_idx,
                )
            time.sleep(0.5)

        mon.run()


if __name__ == "__main__":
    main()