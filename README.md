# LogMon

Zero-dependency Python web server for monitoring live logs and plotting events of interest in real time.

## Install

```bash
pip install git+https://github.com/kelexelek/logmon.git
```

For local development from a cloned repository:

```bash
pip install -e .
python3 examples/demo.py
```

## Quickstart

```python
from datetime import datetime, timezone
from logmon import LogMon

mon = LogMon(port=8080, open_browser=True)

ts = datetime.now(timezone.utc)
idx = mon.add_log("[INFO    ] main.py:42   Allocated buffer", timestamp=ts)

# Staircase (sample-and-hold) event series
mon.add_staircase_sample(
    units="bytes",
    title="Heap Usage",
    path=["Memory", "Heap"],
    metrics={"used": 1024, "reserved": 2048},
    timestamp=ts,
    log_index=idx,
)

# Vertical-stem point event series (0 -> value)
mon.add_point_sample(
    units="ms",
    title="GC Pause",
    path=["Runtime", "GC"],
    metrics={"pause_ms": 18},
    timestamp=ts,
    log_index=idx,
)

mon.run()  # Blocks until Ctrl+C
```

## Features

- **Events Tab:** Live SSE-streamed staircase (sample-and-hold) and point (vertical-stem) plots organized in a collapsible hierarchy for tracking events and state changes of interest.
- **Logs Tab:** Paginated 500-line live log monitor with smart auto-scroll tailing and `Ctrl+F` / `Cmd+F` full-log search (50 lines before + 450 lines after each match).
- **Event-to-Log Linking:** Double-click any plotted event to jump directly to its corresponding line in the log stream.
- **Zero Dependencies:** Uses only the Python standard library on the server (`http.server`, `threading`, `queue`).

## Credits

Originally written by Gemini.

## License

Released under the [Zero-Clause BSD (0BSD)](LICENSE) license — free for any use with no attribution required.