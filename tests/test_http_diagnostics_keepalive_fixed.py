import http.client
import importlib.util
import pathlib
import threading
import time
import unittest
from http.server import ThreadingHTTPServer

SERVER_PATH = pathlib.Path(__file__).resolve().parent.parent / "server.py"
spec = importlib.util.spec_from_file_location("bynex_server_keepalive_test", SERVER_PATH)
server_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(server_module)


class KeepAliveHandler(server_module.BynexHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


class HttpKeepAliveDiagnosticsTests(unittest.TestCase):
    def setUp(self):
        with server_module.lock:
            server_module.http_metrics.update({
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
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), KeepAliveHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def _wait_for(self, predicate, timeout=2):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.01)
        return predicate()

    def test_active_handler_counts_keep_alive_connection_not_each_request(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=2)
        try:
            connection.request("GET", "/first")
            response = connection.getresponse()
            response.read()
            self.assertEqual(response.status, 200)
            self.assertTrue(self._wait_for(lambda: server_module.http_metrics_snapshot()["active_handlers"] == 1))

            connection.request("GET", "/second")
            response = connection.getresponse()
            response.read()
            self.assertEqual(response.status, 200)

            # The client can receive the response just before the handler
            # finishes its finally block and records the request. Wait for
            # the diagnostic counter rather than racing the server thread.
            self.assertTrue(self._wait_for(
                lambda: server_module.http_metrics_snapshot()["requests_total"] == 2
            ))
            snapshot = server_module.http_metrics_snapshot()
            self.assertEqual(snapshot["active_handlers"], 1)
            self.assertEqual(snapshot["errors_4xx"], 0)
        finally:
            connection.close()

        self.assertTrue(self._wait_for(lambda: server_module.http_metrics_snapshot()["active_handlers"] == 0))


if __name__ == "__main__":
    unittest.main()
