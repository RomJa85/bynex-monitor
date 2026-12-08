import json
import threading
import time
import unittest
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import urlopen

import server


class HttpDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        with server.lock:
            server.http_metrics.update({
                "active_handlers": 0,
                "peak_active_handlers": 0,
                "requests_total": 0,
                "errors_4xx": 0,
                "errors_5xx": 0,
                "no_response": 0,
                "status_codes": {},
                "routes": {},
                "last_request_at": None,
            })
            for key in list(server.timing_samples):
                if key.startswith("http_request_total:"):
                    del server.timing_samples[key]

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.BynexHandler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = "http://127.0.0.1:{}".format(self.httpd.server_address[1])

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)

    def test_http_requests_count_success_and_client_error(self):
        with urlopen(self.base_url + "/api/wallet-balance", timeout=3) as response:
            self.assertEqual(response.status, 200)
            json.loads(response.read().decode("utf-8"))

        with self.assertRaises(HTTPError) as error:
            urlopen(self.base_url + "/missing-diagnostics-test", timeout=3)

        self.assertEqual(error.exception.code, 404)
        error.exception.close()

        deadline = time.monotonic() + 2
        metrics = server.http_metrics_snapshot()
        while (metrics["requests_total"] < 2 or metrics["active_handlers"] != 0) and time.monotonic() < deadline:
            time.sleep(0.01)
            metrics = server.http_metrics_snapshot()
        self.assertEqual(metrics["requests_total"], 2)
        self.assertEqual(metrics["status_codes"].get("200"), 1)
        self.assertEqual(metrics["status_codes"].get("404"), 1)
        self.assertEqual(metrics["errors_4xx"], 1)
        self.assertEqual(metrics["routes"].get("/api/wallet-balance"), 1)
        self.assertEqual(metrics["routes"].get("static/other"), 1)
        self.assertEqual(metrics["active_handlers"], 0)
        self.assertGreaterEqual(metrics["peak_active_handlers"], 1)

    def test_no_response_is_counted_separately(self):
        server.record_http_request("/api/test-no-response", 0.01, None)
        metrics = server.http_metrics_snapshot()
        self.assertEqual(metrics["requests_total"], 1)
        self.assertEqual(metrics["no_response"], 1)
        self.assertEqual(metrics["status_codes"], {})

    def test_route_cardinality_is_bounded(self):
        for index in range(server.HTTP_DIAGNOSTICS_MAX_ROUTES + 25):
            server.record_http_request("/api/generated-{}".format(index), 0.01, 200)
        metrics = server.http_metrics_snapshot()
        self.assertLessEqual(len(metrics["routes"]), server.HTTP_DIAGNOSTICS_MAX_ROUTES)
        self.assertIn("other", metrics["routes"])

    def test_snapshot_nested_maps_are_independent(self):
        server.record_http_request("/api/snapshot-test", 0.01, 200)
        snapshot = server.http_metrics_snapshot()
        snapshot["status_codes"]["200"] = 999
        snapshot["routes"].clear()
        current = server.http_metrics_snapshot()
        self.assertEqual(current["status_codes"]["200"], 1)
        self.assertEqual(current["routes"].get("/api/snapshot-test"), 1)


if __name__ == "__main__":
    unittest.main()
