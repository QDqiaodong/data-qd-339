"""Persist the latest complete metrics scrape and expose bounded stale values."""

from concurrent.futures import Future
from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import math
import re
import socket
import sqlite3
from threading import Condition, Lock, Thread


MAX_RESPONSE = 64 * 1024
METRIC = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
MAX_TARGETS = 64
MAX_PENDING = 64
MAX_CHECK_TARGETS = 32


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate metric")
    return result


def _pull_on(connection, path):
    """Perform one GET on an existing connection and interpret the response."""
    try:
        connection.request("GET", path)
        with connection.getresponse() as response:
            if response.status != 200:
                return f"http_{response.status}", {}
            declared = response.length
            body = response.read(MAX_RESPONSE + 1)
        if declared is not None and len(body) < min(declared, MAX_RESPONSE + 1):
            return "transport_error", {}
        if len(body) > MAX_RESPONSE:
            return "too_large", {}
        values = json.loads(body.decode("utf-8"), object_pairs_hook=_unique_object)
        if not isinstance(values, dict) or any(
            not METRIC.fullmatch(name) or type(value) not in (int, float) or not math.isfinite(value)
            for name, value in values.items()
        ):
            return "invalid_metrics", {}
        return "ok", values
    except (ValueError, OverflowError, RecursionError):
        return "invalid_metrics", {}
    except (OSError, HTTPException):
        return "transport_error", {}


def _pull(host, port, path, timeout):
    connection = HTTPConnection(host, port, timeout=timeout)
    try:
        return _pull_on(connection, path)
    finally:
        connection.close()


class _InterruptibleConnection(HTTPConnection):
    """HTTPConnection whose blocking read can be broken from another thread.

    A plain ``close()`` does not interrupt a thread parked in
    ``getresponse()``: the response's socket file object keeps the file
    descriptor alive until that thread unwinds. Shutting the underlying
    socket down instead makes the blocked read return, and the flag covers
    the race where an interruption arrives before ``connect`` ran.
    """

    def __init__(self, host, port, timeout):
        super().__init__(host, port, timeout=timeout)
        self._raw_socket = None
        self._interrupted_early = False

    def interrupt(self):
        self._interrupted_early = True
        sock = self._raw_socket
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def connect(self):
        super().connect()
        self._raw_socket = self.sock
        if self._interrupted_early:
            self.interrupt()
            self._interrupted_early = False


class Store:
    def __init__(self, path, *, freshness):
        if type(freshness) is not int or freshness <= 0:
            raise ValueError("freshness must be a positive tick count")
        self.path, self.freshness = path, freshness
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS targets (
                    id TEXT PRIMARY KEY, attempt INTEGER NOT NULL, result TEXT NOT NULL,
                    success INTEGER
                );
                CREATE TABLE IF NOT EXISTS samples (
                    id TEXT NOT NULL REFERENCES targets(id), metric TEXT NOT NULL,
                    value TEXT NOT NULL, PRIMARY KEY(id, metric)
                ) WITHOUT ROWID;
            """)

    @contextmanager
    def _transaction(self, *, write=False):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db

    def _read_locked(self, db, target, now):
        row = db.execute("SELECT attempt, result, success FROM targets WHERE id = ?",
                         (target,)).fetchone()
        if row is None:
            return "unseen", {}
        attempt, result, success = row
        if type(now) is not int or now < attempt:
            raise ValueError("read tick precedes the latest observation")
        if success is None or now - success >= self.freshness:
            return "stale", {}
        values = db.execute("SELECT metric, value FROM samples WHERE id = ? ORDER BY metric",
                            (target,))
        return ("fresh" if result == "ok" else "retained",
                {metric: json.loads(value) for metric, value in values})

    def record(self, target, tick, result, values):
        """Persist an already completed GET, using the same rules as ``scrape``."""
        if type(tick) is not int or tick < 0:
            raise ValueError("expected a nonnegative scrape tick")
        if not isinstance(values, dict):
            raise ValueError("values must be a metric dict")
        with self._transaction(write=True) as db:
            prior = db.execute("SELECT attempt FROM targets WHERE id = ?", (target,)).fetchone()
            if prior and prior[0] >= tick:
                return "out_of_order"
            success = tick if result == "ok" else None
            db.execute("""
                INSERT INTO targets VALUES (?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET attempt = excluded.attempt,
                  result = excluded.result, success = coalesce(excluded.success, targets.success)
            """, (target, tick, result, success))
            if success is not None:
                db.execute("DELETE FROM samples WHERE id = ?", (target,))
                db.executemany("INSERT INTO samples VALUES (?, ?, ?)",
                               ((target, metric, json.dumps(value))
                                for metric, value in values.items()))
        return result

    def scrape(self, target, tick, host, port, *, path="/metrics", timeout=2):
        if type(tick) is not int or tick < 0:
            raise ValueError("expected a nonnegative scrape tick")
        result, values = _pull(host, port, path, timeout)
        return self.record(target, tick, result, values)

    def latest(self, target):
        """Return ``(attempt, result)`` for the target, or ``None`` if unseen."""
        with self._transaction() as db:
            row = db.execute("SELECT attempt, result FROM targets WHERE id = ?",
                             (target,)).fetchone()
        return tuple(row) if row is not None else None

    def visible(self, target, now):
        with self._transaction() as db:
            return self._read_locked(db, target, now)

    def view(self, targets, now):
        """Read every target in a single transaction for one consistent snapshot."""
        members = list(targets)
        snapshot = {}
        with self._transaction() as db:
            for target in members:
                snapshot[target] = self._read_locked(db, target, now)
        return snapshot


_QUEUED = "queued"
_RUNNING = "running"
_SETTLING = "settling"
_DONE = "done"


class _ScrapeFuture(Future):
    """A Future callers may observe but never cancel or write to."""

    def cancel(self):
        return False

    def cancelled(self):
        return False


class _Item:
    __slots__ = ("target", "tick", "future", "state", "resolution", "interrupted",
                 "connection", "result", "seq")

    def __init__(self, target, tick, seq):
        self.target = target
        self.tick = tick
        self.future = _ScrapeFuture()
        self.state = _QUEUED
        self.resolution = False
        self.interrupted = False
        self.connection = None
        self.result = None
        self.seq = seq


class Collector:
    """Share a bounded pool of HTTP connections across many scrape targets.

    ``submit`` schedules ordinary background scrapes and coalesces repeated
    submissions for the same ``(target, tick)`` onto one GET. ``check`` runs
    serial threshold evaluations and may promote a scrape to priority
    "resolution" work, interrupting an ordinary request to free a slot when
    every slot is blocked. Interrupted requests produce no attempt and resume
    on their original tick afterwards.
    """

    def __init__(self, store, endpoints, *, slots=2, timeout=2):
        if not isinstance(endpoints, dict) or not (1 <= len(endpoints) <= MAX_TARGETS):
            raise ValueError("endpoints must map between 1 and 64 targets")
        prepared = {}
        for target, endpoint in endpoints.items():
            if not isinstance(target, str) or not target:
                raise ValueError("target ids must be non-empty strings")
            if not isinstance(endpoint, tuple) or len(endpoint) != 3:
                raise ValueError("each endpoint must be a (host, port, path) tuple")
            host, port, path = endpoint
            if not isinstance(host, str) or not host:
                raise ValueError("host must be a non-empty string")
            if type(port) is not int or not (1 <= port <= 65535):
                raise ValueError("port must be an integer between 1 and 65535")
            if not isinstance(path, str) or not path.startswith("/"):
                raise ValueError("path must start with '/'")
            prepared[target] = (host, port, path)
        if type(slots) is not int or not (2 <= slots <= 8):
            raise ValueError("slots must be an integer between 2 and 8")
        if type(timeout) not in (int, float) or timeout <= 0 or not math.isfinite(timeout):
            raise ValueError("timeout must be a positive finite number")
        self._store = store
        self._endpoints = prepared
        self.slots = slots
        self.timeout = timeout
        self._cond = Condition(Lock())
        self._work = {}
        self._pending = 0
        self._active = 0
        self._seq = 0
        self._closed = False
        self._check_lock = Lock()
        self._threads = []
        self._scheduler = Thread(target=self._schedule, name="scrape-scheduler", daemon=True)
        self._scheduler.start()

    # -- scheduling -------------------------------------------------------

    def _schedule(self):
        with self._cond:
            while True:
                self._threads = [thread for thread in self._threads if thread.is_alive()]
                if self._closed and self._pending == 0:
                    return
                resolution = None
                ordinary = None
                for item in self._work.values():
                    if item.state != _QUEUED:
                        continue
                    if item.resolution:
                        resolution = item
                        break
                    if ordinary is None:
                        ordinary = item
                if resolution is not None:
                    if self._active < self.slots:
                        self._launch(resolution)
                        continue
                    # All slots are blocked: interrupt one ordinary request,
                    # keeping at least one ordinary connection alive. A victim
                    # must exist: a single target/tick has at most one item, so
                    # the slots cannot both belong to this resolution item.
                    victim = self._victim()
                    if victim is None:
                        # Defensive: wait for a runner to free a slot rather
                        # than spin without making progress.
                        self._cond.wait()
                        continue
                    victim.interrupted = True
                    victim.connection.interrupt()
                    self._cond.wait()
                    continue
                # Ordinary work uses any free slot. Resolution work only
                # takes a slot when it actually needs one, so an in-flight
                # ordinary request is never displaced speculatively.
                if ordinary is not None and self._active < self.slots:
                    self._launch(ordinary)
                    continue
                self._cond.wait()

    def _victim(self):
        for item in self._work.values():
            if item.state == _RUNNING and not item.resolution:
                return item
        return None

    def _launch(self, item):
        host, port, _ = self._endpoints[item.target]
        connection = _InterruptibleConnection(host, port, self.timeout)
        item.connection = connection
        item.state = _RUNNING
        item.interrupted = False
        self._active += 1
        thread = Thread(target=self._run, args=(item,), daemon=True)
        self._threads.append(thread)
        thread.start()

    def _run(self, item):
        connection = item.connection
        path = self._endpoints[item.target][2]
        try:
            try:
                result, values = _pull_on(connection, path)
            except Exception:  # never let a runner die holding slot capacity
                result, values = "transport_error", {}
        finally:
            # Capacity is released only once the real connection is closed.
            connection.close()
        with self._cond:
            interrupted = item.interrupted
            if interrupted:
                # No attempt, no last-good change, Future stays incomplete:
                # requeue and continue on the original tick.
                item.state = _QUEUED
                item.interrupted = False
            else:
                item.state = _SETTLING
            item.connection = None
            self._active -= 1
            self._cond.notify_all()
        if interrupted:
            return
        stored = self._store.record(item.target, item.tick, result, values)
        with self._cond:
            item.state = _DONE
            item.result = stored
            self._pending -= 1
            item.future.set_result(stored)
            self._cond.notify_all()

    #-- public API --------------------------------------------------------

    @property
    def active_connections(self):
        with self._cond:
            return self._active

    @property
    def pending(self):
        with self._cond:
            return self._pending

    def submit(self, target, tick):
        """Schedule a scrape; returns a Future holding the scrape result."""
        if not isinstance(target, str) or target not in self._endpoints:
            raise ValueError("unknown target")
        if type(tick) is not int or tick < 0:
            raise ValueError("expected a nonnegative scrape tick")
        with self._cond:
            if self._closed:
                raise RuntimeError("collector is closed")
            item = self._work.get((target, tick))
            if item is not None:
                # Queued, in-flight, or already settled at this tick: every
                # caller shares the single attempt and its original result.
                return item.future
            row = self._store.latest(target)
            if row is not None and row[0] >= tick:
                future = _ScrapeFuture()
                future.set_result(row[1] if row[0] == tick else "out_of_order")
                return future
            for other in self._work.values():
                if other.target == target and other.state != _DONE:
                    raise RuntimeError("target has unsettled work at a different tick")
            if self._pending >= MAX_PENDING:
                raise RuntimeError("pending work limit of 64 reached")
            for key in [key for key, value in self._work.items()
                        if value.target == target and value.state == _DONE]:
                del self._work[key]
            self._seq += 1
            item = _Item(target, tick, self._seq)
            self._work[(target, tick)] = item
            self._pending += 1
            self._cond.notify_all()
            return item.future

    def check(self, targets, tick, metric, threshold, k):
        """Serial k-of-N threshold evaluation with on-demand resolution."""
        if not isinstance(targets, (list, tuple)):
            raise ValueError("targets must be a list or tuple")
        members = list(targets)
        if not (1 <= len(members) <= MAX_CHECK_TARGETS):
            raise ValueError("check needs between 1 and 32 targets")
        if len(set(members)) != len(members):
            raise ValueError("check targets must be distinct")
        if any(not isinstance(target, str) or target not in self._endpoints
               for target in members):
            raise ValueError("unknown target in check")
        if type(tick) is not int or tick < 0:
            raise ValueError("expected a nonnegative scrape tick")
        if not isinstance(metric, str) or not METRIC.fullmatch(metric):
            raise ValueError("invalid metric name")
        if type(threshold) not in (int, float) or not math.isfinite(threshold):
            raise ValueError("threshold must be a finite number")
        if type(k) is not int or not (1 <= k <= len(members)):
            raise ValueError("k must satisfy 1 <= k <= number of targets")

        with self._check_lock:
            with self._cond:
                if self._closed:
                    raise RuntimeError("collector is closed")
                for target in members:
                    row = self._store.latest(target)
                    if row is not None and row[0] > tick:
                        raise ValueError("tick precedes the latest attempt")
                    for item in self._work.values():
                        if (item.target == target and item.state != _DONE
                                and item.tick != tick):
                            raise RuntimeError("member has unsettled work at another tick")

            return self._check_loop(members, tick, metric, threshold, k)

    def _check_loop(self, members, tick, metric, threshold, k):
        while True:
            snapshot = self._store.view(members, tick)
            high = low = 0
            unknown = []
            for target in members:
                status, values = snapshot[target]
                if status == "fresh" and metric in values:
                    if values[metric] >= threshold:
                        high += 1
                    else:
                        low += 1
                else:
                    unknown.append(target)
            if high >= k:
                return "firing"
            if low > len(members) - k:
                return "clear"

            candidate = None
            with self._cond:
                for target in unknown:
                    item = self._work.get((target, tick))
                    if item is not None and item.state == _DONE:
                        continue  # probed this tick: failure/missing metric
                    row = self._store.latest(target)
                    if item is None and row is not None and row[0] == tick:
                        continue  # settled directly in the Store this tick
                    candidate = target
                    break
            if candidate is None:
                return "unknown"

            future = self.submit(candidate, tick)
            with self._cond:
                item = self._work.get((candidate, tick))
                if item is not None:
                    # Promote queued work; share work already in flight.
                    item.resolution = True
                    self._cond.notify_all()
            # If the tick was settled out-of-band the future is already
            # complete and there is no item to wait on; the next loop simply
            # reads the fresh view. Otherwise block until the shared GET lands.
            if not future.done():
                future.result()

    def close(self):
        """Wait for all accepted work to finish and release resources."""
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._cond.notify_all()
            while self._pending:
                self._cond.wait()
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=5)
        self._scheduler.join(timeout=5)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
