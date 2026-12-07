# Metric scrape freshness

`Store.scrape` makes a real HTTP GET and records the result for a target in SQLite. A successful response is a full UTF-8 JSON object of metric names and finite numeric values, at most 64 KiB. A successful response replaces that target's series, including when the source stops publishing a previously present name. A transport error, non-200 response, or malformed metric object leaves the last good sample intact. An observation at or before a stored attempt's tick yields `out_of_order`.

`visible(target, now)` reports `unseen`, `fresh`, `retained`, or `stale` with the corresponding metrics. `retained` means the latest attempt failed and the latest success is still within the freshness interval. At the exact expiry tick the metrics become invisible. Supply ticks from a consistent monotonic timeline across callers and process restarts. Read and update each target independently. This baseline retains the latest observation and latest successful snapshot and accepts endpoints supplied by the caller.

## Run locally

Python 3.9+ with standard library SQLite. The demo uses synthetic CPU and queue metrics on a real loopback HTTP server, a temporary database, and explicit ticks.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
initial=('fresh', {'cpu': 4, 'queue': 2})
scrape=http_503 after_reopen=('retained', {'cpu': 4, 'queue': 2}) at_expiry=('stale', {})
recovered=('fresh', {'cpu': 5})
```
