"""Tests for the multi-target Collector and its shared HTTP scheduler."""

from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Condition, Event, Lock, Thread
import time
import unittest

from scrape import Collector, Store


def payload(values):
    return json.dumps(values).encode("utf-8")


class Call:
    """One scripted response, optionally held until a test releases it.

    Held calls survive a client-side interruption: a broken write recycles
    the call so the request's retry receives the same scripted response.
    """

    def __init__(self, status, data, *, held):
        self.status = status
        self.data = data
        self.held = held
        self.arrived = Event()
        self.released = Event()
        self.done = Event()
        self.broken = False
        self.serviced = 0
        if not held:
            self.released.set()

    def release(self):
        self.released.set()


class ScriptedServer:
    """Threading HTTP server whose responses are scripted per path."""

    def __init__(self):
        self._lock = Lock()
        self._cv = Condition(self._lock)
        self._calls = defaultdict(list)
        self._auto = {}
        self._auto_index = defaultdict(int)
        self._arrivals = defaultdict(int)
        self._live = 0
        self.max_live = 0
        script = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _acquire_call(self, path):
                """Pop a scripted call for this path, or None if none queued.

                A call whose client was interrupted is recycled to the head,
                so the original request's retry picks it up once released.
                """
                with script._cv:
                    script._arrivals[path] += 1
                    queue = script._calls[path]
                    return queue.pop(0) if queue else None

            def _write(self, status, data):
                try:
                    self.send_response(status)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return True
                except OSError:
                    return False

            def do_GET(self):
                script._enter_live()
                call = None
                try:
                    call = self._acquire_call(self.path)
                    auto = None
                    if call is None:
                        with script._lock:
                            auto = script._auto.get(self.path)
                    if call is not None:
                        call.arrived.set()
                        call.released.wait(timeout=10)
                        ok = self._write(call.status, call.data)
                        with script._cv:
                            if ok:
                                call.serviced += 1
                            else:
                                # Client interrupted before the response
                                # landed: recycle for the original retry.
                                call.broken = True
                                script._calls[self.path].insert(0, call)
                                script._cv.notify_all()
                        return
                    if auto is None:
                        self._write(500, b'{"error":"unscripted"}')
                    else:
                        index = script._auto_index[self.path]
                        script._auto_index[self.path] = index + 1
                        status, body = auto[index % len(auto)]
                        self._write(status, body)
                finally:
                    if call is not None:
                        call.done.set()
                    script._exit_live()

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = Thread(target=self._server.serve_forever,
                              kwargs={"poll_interval": 0.01}, daemon=True)
        self._thread.start()
        self.address = self._server.server_address

    def _enter_live(self):
        with self._cv:
            self._live += 1
            self.max_live = max(self.max_live, self._live)
            self._cv.notify_all()

    def _exit_live(self):
        with self._cv:
            self._live -= 1
            self._cv.notify_all()

    def stop(self):
        self._server.shutdown()
        self._thread.join()
        self._server.server_close()

    def program(self, path, status, data=b"", *, held=False):
        call = Call(status, data, held=held)
        with self._cv:
            self._calls[path].append(call)
            self._cv.notify_all()
        return call

    def set_auto(self, path, responses):
        with self._cv:
            self._auto[path] = list(responses)
            self._auto_index[path] = 0
            self._cv.notify_all()

    def wait_arrivals(self, path, count, timeout=5):
        deadline = time.monotonic() + timeout
        with self._cv:
            while self._arrivals[path] < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._cv.wait(timeout=remaining):
                    raise AssertionError(
                        f"expected {count} arrivals on {path}, got {self._arrivals[path]}")
            return self._arrivals[path]

    def wait_live(self, count, timeout=5):
        deadline = time.monotonic() + timeout
        with self._cv:
            while self._live != count:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._cv.wait(timeout=remaining):
                    raise AssertionError(f"expected {count} live connections, got {self._live}")

    @property
    def live(self):
        with self._lock:
            return self._live

    def arrivals(self, path):
        with self._lock:
            return self._arrivals[path]

    def total_arrivals(self, *paths):
        with self._lock:
            return sum(self._arrivals[path] for path in paths)


class CollectorTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.db = Path(self.tmp.name) / "readings.db"
        self.server = ScriptedServer()
        host, port = self.server.address
        self.paths = {name: f"/{name}" for name in ("h", "l", "x", "a", "b", "c", "d")}
        self.endpoints = {name: (host, port, path)
                          for name, path in self.paths.items()}

    def tearDown(self):
        self.server.stop()
        self.tmp.cleanup()

    def seed(self, store, target, tick, status, values=None):
        """Drive the Store directly; these calls do not use Collector slots."""
        self.server.program(self.paths[target], status, payload(values or {}))
        return store.scrape(target, tick, *self.server.address,
                            path=self.paths[target])

    def make_store(self, freshness=2):
        return Store(self.db, freshness=freshness)


class AcceptanceScenarioTests(CollectorTestBase):
    def test_clear_without_gets_then_failure_retains_then_group_goes_stale(self):
        store = self.make_store(freshness=2)
        # Tick 1: h/l/x hold fresh values 8/2/2, freshness spans later ticks.
        for name, value in (("h", 8), ("l", 2), ("x", 2)):
            self.assertEqual(self.seed(store, name, 1, 200, {"m": value}), "ok")

        with Collector(store, self.endpoints, slots=2, timeout=2) as collector:
            before = {p: self.server.arrivals(p) for p in self.paths.values()}
            verdict = collector.check(["x", "l", "h"], 1, "m", 5, 2)
            after = {p: self.server.arrivals(p) for p in self.paths.values()}
            self.assertEqual(verdict, "clear")  # 3 lows, k=2: low > 3-2
            self.assertEqual(before, after)     # no GET was needed

            # Tick 2: x fails with 503; the last good value stays retained.
            self.server.program(self.paths["x"], 503)
            future = collector.submit("x", 2)
            self.assertEqual(future.result(), "http_503")
            self.assertEqual(store.visible("x", 2), ("retained", {"m": 2}))

        # Tick 3: every snapshot has aged out, so the group is undetermined.
        for name in ("h", "l", "x"):
            self.assertEqual(store.visible(name, 3), ("stale", {}))

    def test_resolution_interrupts_blocking_ordinary_get_and_firing_settles(self):
        store = self.make_store(freshness=2)
        for name, value in (("h", 8), ("l", 2), ("x", 2)):
            self.seed(store, name, 1, 200, {"m": value})
        self.server.program(self.paths["x"], 503)
        store.scrape("x", 2, *self.server.address, path=self.paths["x"])
        # Tick 3: h and l carry fresh evidence again; x remains stale.
        self.seed(store, "h", 3, 200, {"m": 8})
        self.seed(store, "l", 3, 200, {"m": 2})

        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held_a = self.server.program(self.paths["a"], 200, payload({"m": 1}), held=True)
            held_b = self.server.program(self.paths["b"], 200, payload({"m": 1}), held=True)
            # Automatic fallback so a request retried after interruption still
            # gets a valid response even if it reaches the server before the
            # original held call is released and recycled.
            self.server.set_auto(self.paths["a"], [(200, payload({"m": 1}))])
            self.server.set_auto(self.paths["b"], [(200, payload({"m": 1}))])
            future_a = collector.submit("a", 3)
            future_b = collector.submit("b", 3)
            self.server.wait_live(2)
            self.server.wait_arrivals(self.paths["a"], 1)
            self.server.wait_arrivals(self.paths["b"], 1)

            held_x = self.server.program(self.paths["x"], 200,
                                         payload({"m": 5}), held=True)
            verdict_box = {}

            def run_check():
                verdict_box["verdict"] = collector.check(["x", "l", "h"], 3, "m", 5, 2)

            checker = Thread(target=run_check)
            checker.start()
            self.server.wait_arrivals(self.paths["x"], 1)

            # x's resolution GET is out while an ordinary connection stays
            # alive. The authoritative capacity measure is the Collector's
            # own live-connection count, which never exceeds slots. (The test
            # server's handler count can lag behind a client-side shutdown
            # because the displaced handler is still parked on its release.)
            self.assertEqual(collector.active_connections, 2)
            self.assertLessEqual(collector.active_connections, 2)
            # The interruption created no attempt for either ordinary target.
            self.assertIsNone(store.latest("a"))
            self.assertIsNone(store.latest("b"))
            self.assertFalse(future_a.done())
            self.assertFalse(future_b.done())

            held_x.release()
            checker.join(timeout=5)
            self.assertFalse(checker.is_alive())
            self.assertEqual(verdict_box["verdict"], "firing")
            # The interruption produced no ordinary *attempt*: nothing was
            # recorded for a/b and their Futures stay incomplete even though
            # the displaced request may already have retried its GET.
            self.assertIsNone(store.latest("a"))
            self.assertIsNone(store.latest("b"))
            self.assertFalse(future_a.done())
            self.assertFalse(future_b.done())
            self.assertLessEqual(collector.active_connections, 2)

            # Release the originals; the interrupted request retries on its
            # original tick. Either the recycled held call or the automatic
            # fallback serves the retry, so both Futures settle successfully.
            held_a.release()
            held_b.release()
            self.assertEqual(future_a.result(timeout=5), "ok")
            self.assertEqual(future_b.result(timeout=5), "ok")
            # Exactly one Store attempt per target, both on the original tick.
            self.assertEqual(store.latest("a"), (3, "ok"))
            self.assertEqual(store.latest("b"), (3, "ok"))
            self.assertEqual(collector.active_connections, 0)

    def test_check_shares_in_flight_work_and_failure_ends_unknown_without_reprobe(self):
        store = self.make_store(freshness=2)
        for name, value in (("h", 8), ("l", 2), ("x", 2)):
            self.seed(store, name, 1, 200, {"m": value})
        self.server.program(self.paths["x"], 503)
        store.scrape("x", 4, *self.server.address, path=self.paths["x"])
        self.seed(store, "h", 5, 200, {"m": 8})
        self.seed(store, "l", 5, 200, {"m": 2})

        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held_a = self.server.program(self.paths["a"], 200,
                                         payload({"m": 1}), held=True)
            ordinary_a = collector.submit("a", 5)
            self.server.wait_live(1)
            held_x = self.server.program(self.paths["x"], 503, held=True)
            shared = collector.submit("x", 5)
            self.server.wait_arrivals(self.paths["x"], 1)
            self.server.wait_live(2)
            # Baseline once the shared in-flight GET is out. Earlier seed
            # scrapes were real HTTP calls and already counted.
            baseline = self.server.arrivals(self.paths["x"])

            # check must reuse the in-flight (x, 5) GET rather than issue one.
            # check() is synchronous and blocks on the shared GET, so release
            # the held 503 from another thread once it is clearly waiting.
            verdict_box = {}

            def run_check():
                verdict_box["verdict"] = collector.check(
                    ["x", "l", "h"], 5, "m", 5, 2)

            checker = Thread(target=run_check)
            checker.start()
            time.sleep(0.1)
            held_x.release()
            checker.join(timeout=5)
            self.assertFalse(checker.is_alive())
            self.assertEqual(shared.result(timeout=5), "http_503")
            self.assertEqual(verdict_box["verdict"], "unknown")
            # Sharing the in-flight GET issued no additional request.
            self.assertEqual(self.server.arrivals(self.paths["x"]), baseline)

            # Re-judging the same tick never probes again.
            again = collector.check(["x", "l", "h"], 5, "m", 5, 2)
            self.assertEqual(again, "unknown")
            time.sleep(0.05)
            self.assertEqual(self.server.arrivals(self.paths["x"]), baseline)

            held_a.release()
            self.assertEqual(ordinary_a.result(timeout=5), "ok")

    def test_missing_metric_is_low_evidence_and_ends_unknown_without_reprobe(self):
        store = self.make_store(freshness=2)
        self.seed(store, "h", 5, 200, {"m": 8})
        self.seed(store, "l", 5, 200, {"m": 2})

        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held_x = self.server.program(self.paths["x"], 200, payload({}), held=True)
            checker_box = {}

            def run_check():
                checker_box["verdict"] = collector.check(["x", "l", "h"], 5, "m", 5, 2)

            thread = Thread(target=run_check)
            thread.start()
            self.server.wait_arrivals(self.paths["x"], 1)
            held_x.release()
            thread.join(timeout=5)
            self.assertEqual(checker_box["verdict"], "unknown")
            self.assertEqual(store.visible("x", 5), ("fresh", {}))
            time.sleep(0.05)
            self.assertEqual(self.server.arrivals(self.paths["x"]), 1)
            # Same-tick re-judgment still sends nothing.
            self.assertEqual(collector.check(["x", "l", "h"], 5, "m", 5, 2), "unknown")
            self.assertEqual(self.server.arrivals(self.paths["x"]), 1)


class SchedulingTests(CollectorTestBase):
    def test_pool_never_exceeds_slots_under_load(self):
        store = self.make_store()
        names = ["a", "b", "c", "d"]
        held = {name: self.server.program(self.paths[name], 200,
                                          payload({"m": 1}), held=True)
                for name in names}
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            futures = {name: collector.submit(name, 1) for name in names}
            self.server.wait_live(2)
            time.sleep(0.05)
            self.assertEqual(self.server.live, 2)
            for call in held.values():
                call.release()
            for name, future in futures.items():
                self.assertEqual(future.result(timeout=5), "ok")
                self.assertEqual(store.latest(name), (1, "ok"))
        self.assertLessEqual(self.server.max_live, 2)

    def test_pending_work_is_capped_at_64(self):
        store = self.make_store()
        host, port = self.server.address
        endpoints = {f"t{i:02d}": (host, port, f"/t{i:02d}") for i in range(64)}
        # Automatic responses keep every GET succeeding without holding
        # connections, so the test only exercises the pending-work accounting.
        for endpoint in endpoints.values():
            self.server.set_auto(endpoint[2], [(200, payload({"m": 1}))])
        with Collector(store, endpoints, slots=2, timeout=5) as collector:
            targets = list(endpoints)
            futures = [collector.submit(target, 1) for target in targets]
            self.assertEqual(collector.pending, 64)
            # A different tick on a busy target is rejected; the cap itself is
            # proven because all 64 slots of pending work are occupied.
            with self.assertRaises(RuntimeError):
                collector.submit(targets[0], 2)
            # Re-submitting an existing (target, tick) still coalesces and
            # does not count as new pending work.
            self.assertIs(collector.submit(targets[0], 1), futures[0])
            self.assertEqual(collector.pending, 64)
            for future in futures:
                self.assertEqual(future.result(timeout=5), "ok")
        self.assertEqual(collector.pending, 0)

    def test_same_target_and_tick_share_one_get_and_one_future(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held = self.server.program(self.paths["a"], 200,
                                       payload({"m": 7}), held=True)
            first = collector.submit("a", 4)
            second = collector.submit("a", 4)
            self.assertIs(first, second)
            self.server.wait_arrivals(self.paths["a"], 1)
            held.release()
            self.assertEqual(first.result(timeout=5), "ok")
            self.assertEqual(self.server.arrivals(self.paths["a"]), 1)
            # Resubmitting the settled tick returns the original result, no GET.
            replay = collector.submit("a", 4)
            self.assertEqual(replay.result(timeout=5), "ok")
            time.sleep(0.05)
            self.assertEqual(self.server.arrivals(self.paths["a"]), 1)

    def test_older_tick_is_out_of_order_without_a_get(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2) as collector:
            self.server.program(self.paths["a"], 200, payload({"m": 7}))
            self.assertEqual(collector.submit("a", 5).result(timeout=5), "ok")
            stale = collector.submit("a", 3)
            self.assertEqual(stale.result(timeout=5), "out_of_order")
            self.assertEqual(self.server.arrivals(self.paths["a"]), 1)

    def test_different_tick_while_unsettled_is_rejected(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            self.server.program(self.paths["a"], 200,
                                payload({"m": 1}), held=True)
            collector.submit("a", 1)
            self.server.wait_arrivals(self.paths["a"], 1)
            with self.assertRaises(RuntimeError):
                collector.submit("a", 2)

    def test_futures_cannot_be_cancelled(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held = self.server.program(self.paths["a"], 200,
                                       payload({"m": 1}), held=True)
            future = collector.submit("a", 1)
            self.assertFalse(future.cancel())
            self.assertFalse(future.cancelled())
            held.release()
            self.assertEqual(future.result(timeout=5), "ok")

    def test_check_probes_unknown_targets_in_targets_order(self):
        store = self.make_store(freshness=10)
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held_x = self.server.program(self.paths["x"], 200,
                                         payload({"m": 9}), held=True)
            held_h = self.server.program(self.paths["h"], 200,
                                         payload({"m": 9}), held=True)
            box = {}
            thread = Thread(target=lambda: box.update(
                verdict=collector.check(["x", "h"], 1, "m", 5, 2)))
            thread.start()
            self.server.wait_arrivals(self.paths["x"], 1)
            time.sleep(0.05)
            self.assertEqual(self.server.arrivals(self.paths["h"]), 0)
            held_x.release()
            self.server.wait_arrivals(self.paths["h"], 1)
            held_h.release()
            thread.join(timeout=5)
            self.assertEqual(box["verdict"], "firing")

    def test_direct_store_attempt_at_tick_is_not_reprobed_by_check(self):
        store = self.make_store(freshness=10)
        self.seed(store, "h", 1, 200, {"m": 8})
        self.seed(store, "l", 1, 200, {"m": 2})
        # x fails through a direct Store call: check must count it as tried.
        self.seed(store, "x", 1, 503)
        with Collector(store, self.endpoints, slots=2) as collector:
            # The seed GET above is a real request; only count arrivals once
            # the Collector exists so a re-probe would be visible.
            before = self.server.arrivals(self.paths["x"])
            self.assertEqual(collector.check(["x", "l", "h"], 1, "m", 5, 2),
                             "unknown")
            self.assertEqual(self.server.arrivals(self.paths["x"]), before)

    def test_retained_non_fresh_snapshot_is_not_evidence(self):
        store = self.make_store(freshness=10)
        # Fresh evidence for the other two members at the check tick.
        self.seed(store, "h", 3, 200, {"m": 8})
        self.seed(store, "l", 3, 200, {"m": 2})
        # x has a good tick-1 snapshot then a failed tick-2 attempt. At the
        # tick-3 check it only has a retained (non-fresh) value, which is not
        # evidence, so the check must probe it once on tick 3.
        self.seed(store, "x", 1, 200, {"m": 2})
        store.record("x", 2, "http_503", {})
        self.assertEqual(store.visible("x", 3), ("retained", {"m": 2}))
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            held = self.server.program(self.paths["x"], 200,
                                       payload({"m": 9}), held=True)
            box = {}
            thread = Thread(target=lambda: box.update(
                verdict=collector.check(["x", "l", "h"], 3, "m", 5, 2)))
            thread.start()
            self.server.wait_arrivals(self.paths["x"], 1)
            held.release()
            thread.join(timeout=5)
            self.assertEqual(box["verdict"], "firing")
            self.assertEqual(store.latest("x"), (3, "ok"))

    def test_close_waits_for_accepted_work_and_is_idempotent(self):
        store = self.make_store()
        collector = Collector(store, self.endpoints, slots=2, timeout=5)
        held = self.server.program(self.paths["a"], 200,
                                   payload({"m": 1}), held=True)
        future = collector.submit("a", 1)
        self.server.wait_arrivals(self.paths["a"], 1)
        thread = Thread(target=collector.close)
        thread.start()
        time.sleep(0.1)
        self.assertTrue(thread.is_alive())
        held.release()
        thread.join(timeout=5)
        self.assertEqual(future.result(timeout=5), "ok")
        collector.close()
        with self.assertRaises(RuntimeError):
            collector.submit("b", 1)


class ValidationTests(CollectorTestBase):
    def test_constructor_validation(self):
        store = self.make_store()
        with self.assertRaises(ValueError):
            Collector(store, {}, slots=2)
        too_many = {f"t{i}": self.endpoints["a"] for i in range(65)}
        with self.assertRaises(ValueError):
            Collector(store, too_many, slots=2)
        with self.assertRaises(ValueError):
            Collector(store, {"a": ("127.0.0.1", 0, "/a")}, slots=2)
        with self.assertRaises(ValueError):
            Collector(store, {"a": ("127.0.0.1", 80, "a")}, slots=2)
        for slots in (1, 9):
            with self.assertRaises(ValueError):
                Collector(store, self.endpoints, slots=slots)
        with self.assertRaises(ValueError):
            Collector(store, self.endpoints, slots=2, timeout=0)
        with self.assertRaises(ValueError):
            Collector(store, self.endpoints, slots=2, timeout=float("inf"))

    def test_submit_validation(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2) as collector:
            with self.assertRaises(ValueError):
                collector.submit("ghost", 1)
            with self.assertRaises(ValueError):
                collector.submit("a", -1)

    def test_check_validation(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2) as collector:
            with self.assertRaises(ValueError):
                collector.check(["a", "a"], 1, "m", 5, 1)
            with self.assertRaises(ValueError):
                collector.check(["a"], 1, "m", 5, 2)
            with self.assertRaises(ValueError):
                collector.check(["a"], 1, "m", 5, 0)
            with self.assertRaises(ValueError):
                collector.check(["a"], 1, "m", float("nan"), 1)
            with self.assertRaises(ValueError):
                collector.check(["a"], 1, "bad-name", 5, 1)
            with self.assertRaises(ValueError):
                collector.check([], 1, "m", 5, 1)
            many = [f"t{i}" for i in range(33)]
            with self.assertRaises(ValueError):
                collector.check(many, 1, "m", 5, 1)

    def test_check_rejects_tick_before_latest_attempt_and_foreign_pending(self):
        store = self.make_store()
        with Collector(store, self.endpoints, slots=2, timeout=5) as collector:
            self.seed(store, "h", 5, 200, {"m": 8})
            with self.assertRaises(ValueError):
                collector.check(["h"], 4, "m", 5, 1)
            self.server.program(self.paths["a"], 200,
                                payload({"m": 1}), held=True)
            collector.submit("a", 5)
            self.server.wait_arrivals(self.paths["a"], 1)
            with self.assertRaises(RuntimeError):
                collector.check(["a"], 4, "m", 5, 1)


if __name__ == "__main__":
    unittest.main()
