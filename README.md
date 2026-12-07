# Metric scrape freshness

`Store.scrape` makes a real HTTP GET and records the result for a target in SQLite. A successful response is a full UTF-8 JSON object of metric names and finite numeric values, at most 64 KiB. A successful response replaces that target's series, including when the source stops publishing a previously present name. A transport error, non-200 response, or malformed metric object leaves the last good sample intact. An observation at or before a stored attempt's tick yields `out_of_order`.

`visible(target, now)` reports `unseen`, `fresh`, `retained`, or `stale` with the corresponding metrics. `retained` means the latest attempt failed and the latest success is still within the freshness interval. At the exact expiry tick the metrics become invisible. Supply ticks from a consistent monotonic timeline across callers and process restarts. Read and update each target independently. This baseline retains the latest observation and latest successful snapshot and accepts endpoints supplied by the caller.

`Store.record(target, tick, result, values)` persists an already-completed GET under the same ordering rules as `scrape` (returning `out_of_order` when the tick is not newer than the stored attempt), and `Store.latest(target)` / `Store.view(targets, now)` expose the latest attempt and one transactionally consistent read across several targets. Direct `Store` calls never use `Collector` connection capacity.

## Shared HTTP scheduling and threshold checks

`Collector(store, endpoints, slots=2, timeout=2)` fronts a `Store` with a bounded pool of real HTTP connections. `endpoints` is a fixed map of 1–64 target ids to `(host, port, path)` tuples and `slots` is between 2 and 8; the Collector never holds more than `slots` live connections at once. `submit(target, tick)` returns a `Future` whose result is the ordinary scrape result string. Repeated submissions for the same `(target, tick)` — queued, in flight, or already settled — share one GET and one Future; an already settled newer tick makes an older submission resolve to `out_of_order` without any GET. A target with unsettled work rejects submissions at a different tick, and at most 64 items may be pending. Futures cannot be cancelled by callers.

`check(targets, tick, metric, threshold, k)` is a serial `k`-of-`N` evaluation over 1–32 distinct targets. Each round reads one consistent snapshot: only a `fresh` snapshot containing `metric` is evidence, values at or above the finite `threshold` count as high and the rest as low. It returns `firing` once the high count reaches `k`, `clear` once the low count makes `k` highs impossible, and otherwise probes still-unknown targets in `targets` order, re-judging after each settlement. A resolution GET shares an in-flight or queued scrape of the same identity; failures, missing metrics, and empty snapshots are not retried within the tick and the verdict becomes `unknown` when no target can be probed.

When every slot is blocked by ordinary work, a resolution GET interrupts one ordinary request — keeping at least one ordinary connection alive — so the priority GET can always be issued. Interrupting closes the real connection (which is what frees capacity), produces no attempt, does not change the last good value, and leaves the original Future incomplete; the request then resumes on its original tick and eventually delivers its real settlement. `close()` waits for all accepted work to finish and releases the pool.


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
