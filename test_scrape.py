from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from scrape import Store


@contextmanager
def exporter(responses, *, extra_content_length=0):
    responses = iter(responses)

    class Exporter(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_GET(self):
            status, data = next(responses)
            self.send_response(status)
            self.send_header("Content-Length", str(len(data) + extra_content_length))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Exporter) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            thread.join()


def exercise(path):
    store = Store(path, freshness=3)
    responses = [(200, b'{"cpu":4,"queue":2}'), (503, b""), (200, b'{"cpu":5}')]
    with exporter(responses) as endpoint:
        store.scrape("worker", 1, *endpoint)
        first = store.visible("worker", 1)
        failure = store.scrape("worker", 2, *endpoint)
        reopened = Store(path, freshness=3)
        retained = reopened.visible("worker", 2)
        expired = reopened.visible("worker", 4)
        reopened.scrape("worker", 5, *endpoint)
        recovered = reopened.visible("worker", 5)
    return first, failure, retained, expired, recovered


class ScrapeTests(unittest.TestCase):
    def test_failure_retains_values_only_until_the_last_success_ages_out(self):
        with TemporaryDirectory() as folder:
            self.assertEqual(exercise(Path(folder) / "readings.db"), (
                ("fresh", {"cpu": 4, "queue": 2}), "http_503",
                ("retained", {"cpu": 4, "queue": 2}), ("stale", {}),
                ("fresh", {"cpu": 5}),
            ))

    def test_successful_empty_snapshot_withdraws_metrics_immediately(self):
        with TemporaryDirectory() as folder:
            store = Store(Path(folder) / "readings.db", freshness=10)
            responses = [(200, b'{"a":9}'), (200, b'{"a":1,"a":2}'),
                         (200, b'{"a":7}'), (200, b'{}')]
            with exporter(responses) as endpoint:
                self.assertEqual(store.scrape("node", 5, *endpoint), "ok")
                self.assertEqual(store.scrape("node", 7, *endpoint), "invalid_metrics")
                self.assertEqual(store.scrape("node", 6, *endpoint), "out_of_order")
                self.assertEqual(store.visible("node", 7), ("retained", {"a": 9}))
                self.assertEqual(store.scrape("node", 8, *endpoint), "ok")
                self.assertEqual(store.visible("node", 8), ("fresh", {}))

    def test_truncated_http_body_is_not_a_valid_snapshot(self):
        with TemporaryDirectory() as folder:
            store = Store(Path(folder) / "readings.db", freshness=5)
            with exporter([(200, b'{"a":9}')]) as endpoint:
                self.assertEqual(store.scrape("node", 1, *endpoint), "ok")
            with exporter([(200, b'{}')], extra_content_length=3) as endpoint:
                self.assertEqual(store.scrape("node", 2, *endpoint), "transport_error")
            self.assertEqual(store.visible("node", 2), ("retained", {"a": 9}))
