"""Persist the latest complete metrics scrape and expose bounded stale values."""

from contextlib import closing, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import math
import re
import sqlite3


MAX_RESPONSE = 64 * 1024
METRIC = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate metric")
    return result


def _pull(host, port, path, timeout):
    connection = HTTPConnection(host, port, timeout=timeout)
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
    finally:
        connection.close()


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

    def scrape(self, target, tick, host, port, *, path="/metrics", timeout=2):
        if type(tick) is not int or tick < 0:
            raise ValueError("expected a nonnegative scrape tick")
        result, values = _pull(host, port, path, timeout)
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
                               ((target, metric, json.dumps(value)) for metric, value in values.items()))
        return result

    def visible(self, target, now):
        with self._transaction() as db:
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
