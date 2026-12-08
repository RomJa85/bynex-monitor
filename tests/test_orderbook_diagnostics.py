
import threading
import unittest
from http.server import HTTPServer
from unittest.mock import patch
from urllib.error import HTTPError

import server


class OrderBookDiagnosticsTests(unittest.TestCase):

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

    def get_events(self):
        return server.diagnostic_event_store.get_events()

    def request_orderbook(self):
        from urllib.request import urlopen

        return urlopen(
            self.base_url + "/api/orderbook?pair=LTC-USDT",
            timeout=5
        )

    def test_semaphore_timeout_is_recorded(self):
        with patch.object(
            server.orderbook_upstream_semaphore,
            "acquire",
            return_value=False
        ):
            with self.assertRaises(HTTPError) as context:
                self.request_orderbook()

        self.assertEqual(context.exception.code, 504)
        context.exception.close()

        events = self.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["stage"], "semaphore_wait")
        self.assertEqual(events[0]["error_type"], "timeout")

    def test_upstream_http_error_is_recorded(self):
        error = HTTPError(
            "https://bynex.io/",
            503,
            "Service unavailable",
            {},
            None
        )

        with patch.object(server, "urlopen", side_effect=error):
            with self.assertRaises(HTTPError) as context:
                self.request_orderbook()

        self.assertEqual(context.exception.code, 503)
        context.exception.close()

        events = self.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["stage"], "upstream_http")
        self.assertEqual(events[0]["error_type"], "http_error")

    def test_upstream_timeout_is_recorded(self):
        with patch.object(
            server,
            "urlopen",
            side_effect=TimeoutError()
        ):
            with self.assertRaises(HTTPError) as context:
                self.request_orderbook()

        self.assertEqual(context.exception.code, 502)
        context.exception.close()

        events = self.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["stage"], "upstream_http")
        self.assertEqual(events[0]["error_type"], "timeout")

    def test_invalid_json_is_recorded(self):
        response = unittest.mock.MagicMock()
        response.__enter__.return_value = response
        response.read.return_value = b"invalid json"

        with patch.object(server, "urlopen", return_value=response):
            with self.assertRaises(HTTPError) as context:
                self.request_orderbook()

        self.assertEqual(context.exception.code, 502)
        context.exception.close()

        events = self.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["stage"], "upstream_json_parse")
        self.assertEqual(events[0]["error_type"], "invalid_json")

    def test_empty_orderbook_is_recorded(self):
        response = unittest.mock.MagicMock()
        response.__enter__.return_value = response
        response.read.return_value = b'{"bids": [], "asks": []}'

        with patch.object(server, "urlopen", return_value=response):
            with self.assertRaises(HTTPError) as context:
                self.request_orderbook()

        self.assertEqual(context.exception.code, 502)
        context.exception.close()

        events = self.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["stage"], "empty_orderbook")
        self.assertEqual(events[0]["error_type"], "empty_orderbook")


if __name__ == "__main__":
    unittest.main()
