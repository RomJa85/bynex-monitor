import json
import threading
import unittest
from http.server import HTTPServer
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

import server


class DiagnosticApiTests(unittest.TestCase):

    def test_options_allows_github_origin(self):
        request = Request(
            self.base_url + "/api/diagnostics/events",
            headers={
                "Origin": server.GITHUB_ORIGIN,
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "content-type",
            },
            method="OPTIONS"
        )

        with urlopen(request, timeout=5) as response:
            self.assertEqual(response.status, 204)
            self.assertEqual(
                response.headers.get("Access-Control-Allow-Origin"),
                server.GITHUB_ORIGIN
            )
            self.assertIn(
                "POST",
                response.headers.get("Access-Control-Allow-Methods", "")
            )
            self.assertIn(
                "Content-Type",
                response.headers.get("Access-Control-Allow-Headers", "")
            )

    def test_options_allows_local_origin(self):
        request = Request(
            self.base_url + "/api/diagnostics/events",
            headers={
                "Origin": "http://127.0.0.1:8000",
                "Access-Control-Request-Method": "POST",
            },
            method="OPTIONS"
        )

        with urlopen(request, timeout=5) as response:
            self.assertEqual(response.status, 204)
            self.assertEqual(
                response.headers.get("Access-Control-Allow-Origin"),
                "http://127.0.0.1:8000"
            )

    def setUp(self):
        server.diagnostic_event_store.clear()

        self.http_server = HTTPServer(
            ("127.0.0.1", 0),
            server.BynexHandler
        )

        self.thread = threading.Thread(
            target=self.http_server.serve_forever,
            daemon=True
        )
        self.thread.start()

        self.base_url = "http://127.0.0.1:{}".format(
            self.http_server.server_port
        )

    def tearDown(self):
        self.http_server.shutdown()
        self.http_server.server_close()
        self.thread.join(timeout=5)
        server.diagnostic_event_store.clear()

    def request(self, path, method="GET", payload=None):
        data = None
        headers = {
            "Origin": "http://127.0.0.1:8000"
        }

        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"

        request = Request(
            self.base_url + path,
            data=data,
            headers=headers,
            method=method
        )

        return urlopen(request, timeout=5)

    def valid_event(self):
        return {
            "source": "frontend",
            "pair": "LTC-USDT",
            "stage": "backend_request",
            "duration_ms": 1200,
            "attempt": 1,
            "max_attempts": 3,
            "error_type": "timeout",
            "message": "Request timed out",
        }

    def test_diagnostic_journal_files_are_not_served_as_static_files(self):
        for path in (
            "/diagnostics",
            "/diagnostics/events.jsonl",
            "/diagnostics/events.jsonl.1",
        ):
            with self.subTest(path=path):
                with self.assertRaises(HTTPError) as context:
                    self.request(path)
                self.assertEqual(context.exception.code, 404)
                context.exception.close()

    def test_get_returns_empty_event_list(self):
        with self.request("/api/diagnostics/events") as response:
            result = json.loads(response.read().decode("utf-8"))

        self.assertEqual(response.status, 200)
        self.assertEqual(result["events"], [])
        self.assertEqual(result["count"], 0)

    def test_post_accepts_valid_event_and_get_returns_it(self):
        with self.request(
            "/api/diagnostics/events",
            method="POST",
            payload=self.valid_event()
        ) as response:
            result = json.loads(response.read().decode("utf-8"))

        self.assertEqual(response.status, 202)
        self.assertTrue(result["accepted"])

        with self.request("/api/diagnostics/events?pair=LTC-USDT") as response:
            history = json.loads(response.read().decode("utf-8"))

        self.assertEqual(history["count"], 1)
        self.assertEqual(history["events"][0]["pair"], "LTC-USDT")

    def test_post_rejects_invalid_event(self):
        event = self.valid_event()
        event["pair"] = "UNKNOWN-PAIR"

        with self.assertRaises(HTTPError) as context:
            self.request(
                "/api/diagnostics/events",
                method="POST",
                payload=event
            )

        self.assertEqual(context.exception.code, 400)
        context.exception.close()

    def test_post_returns_429_when_rate_limit_is_exceeded(self):
        with patch("server.diagnostic_event_store") as store:
            store.add_event_result.side_effect = [
                "accepted",
                "rate_limited",
            ]

            for expected_status in (202, 429):
                request = Request(
                    self.base_url + "/api/diagnostics/events",
                    data=json.dumps(self.valid_event()).encode("utf-8"),
                    headers={
                        "Content-Type": "application/json",
                        "Origin": "http://127.0.0.1:8000",
                    },
                    method="POST",
                )

                if expected_status == 202:
                    with urlopen(request, timeout=5) as response:
                        self.assertEqual(response.status, expected_status)
                else:
                    with self.assertRaises(HTTPError) as context:
                        urlopen(request, timeout=5)

                    self.assertEqual(context.exception.code, expected_status)
                    context.exception.close()

    def test_get_rejects_invalid_limit(self):
        with self.assertRaises(HTTPError) as context:
            self.request("/api/diagnostics/events?limit=500")

        self.assertEqual(context.exception.code, 400)
        context.exception.close()

    def test_post_rejects_oversized_request(self):
        request = Request(
            self.base_url + "/api/diagnostics/events",
            data=b"x" * 4097,
            headers={
                "Content-Type": "application/json",
                "Origin": "http://127.0.0.1:8000",
            },
            method="POST"
        )

        with self.assertRaises(HTTPError) as context:
            urlopen(request, timeout=5)

        self.assertEqual(context.exception.code, 400)
        context.exception.close()


if __name__ == "__main__":
    unittest.main()