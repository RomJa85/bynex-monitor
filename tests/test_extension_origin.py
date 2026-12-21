import json
import threading
import unittest
from http.server import ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

import server


EXTENSION = server.EXTENSION_ORIGIN
BYNEX = server.BYNEX_ORIGIN
OTHER_EXT = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
FOREIGN = "https://evil.example"

ROUTES = (
    "/api/wallet-balance",
    "/api/wallet-assets",
    "/api/wallet-extended",
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions",
)

PAYLOADS = {
    "/api/wallet-balance": {"currency": "BYN", "balance": "100.00"},
    "/api/wallet-assets": {"assets": [{"currency": "BYN", "balance": 1, "ordersAmount": 0}]},
    "/api/wallet-extended": {
        "event_id": "ext-origin-1",
        "assets": [{"currency": "BYN", "balance": "1", "ordersAmount": "0"}],
    },
    "/api/bynex-connection": {"page_present": True, "api_check": True, "auth_state": "authenticated"},
    "/api/orders/snapshot": {"orders": []},
    "/api/orders/transactions": {"order_id": "1", "transactions": []},
}


class ExtensionOriginTests(unittest.TestCase):
    def setUp(self):
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.BynexHandler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = "http://127.0.0.1:{}".format(self.httpd.server_address[1])

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)

    def _post(self, path, origin, payload=None):
        data = json.dumps(payload if payload is not None else PAYLOADS[path]).encode()
        req = Request(
            self.base + path,
            data=data,
            headers={"Origin": origin, "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, resp.read()
        except HTTPError as exc:
            return exc.code, exc.read()

    def _post_with_headers(self, path, origin, payload=None):
        data = json.dumps(payload if payload is not None else PAYLOADS[path]).encode()
        req = Request(
            self.base + path,
            data=data,
            headers={"Origin": origin, "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers)
        except HTTPError as exc:
            return exc.code, dict(exc.headers)

    def _get(self, path, origin):
        req = Request(self.base + path, headers={"Origin": origin}, method="GET")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, resp.read()
        except HTTPError as exc:
            return exc.code, exc.read()

    def _get_without_origin_with_headers(self, path):
        req = Request(self.base + path, method="GET")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers)
        except HTTPError as exc:
            return exc.code, dict(exc.headers)

    def _get_with_headers(self, path, origin):
        req = Request(self.base + path, headers={"Origin": origin}, method="GET")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers)
        except HTTPError as exc:
            return exc.code, dict(exc.headers)

    def _options(self, path, origin):
        req = Request(self.base + path, headers={"Origin": origin}, method="OPTIONS")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers)
        except HTTPError as exc:
            return exc.code, dict(exc.headers)

    def test_bynex_and_extension_accepted_others_rejected(self):
        for path in ROUTES:
            bynex = self._post(path, BYNEX)
            self.assertNotEqual(bynex[0], 403, path)
            ext = self._post(path, EXTENSION)
            self.assertNotEqual(ext[0], 403, path)
            other = self._post(path, OTHER_EXT)
            self.assertEqual(other[0], 403, path)
            foreign = self._post(path, FOREIGN)
            self.assertEqual(foreign[0], 403, path)

    def test_bridge_config_is_not_available_over_http(self):
        status, _ = self._get("/api/bridge-config", EXTENSION)
        self.assertEqual(status, 404)

    def test_bridge_config_publish_is_loopback_only_and_revision_checked(self):
        saved = {
            "revision": 42,
            "bridge": {"session_activity_base_ms": 50000},
        }
        body = json.dumps({"revision": 42}).encode()
        request = Request(
            self.base + "/api/bridge-config-publish",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with patch.object(server, "load_settings", return_value=(saved, True)):
            with urlopen(request, timeout=5) as response:
                self.assertEqual(response.status, 202)
                self.assertEqual(json.loads(response.read())["revision"], 42)
        queued = server.bridge_config_updates.get_nowait()
        self.assertEqual(queued["revision"], 42)
        self.assertEqual(queued["settings"], saved["bridge"])

        mismatch = json.dumps({"revision": 41}).encode()
        bad_request = Request(
            self.base + "/api/bridge-config-publish",
            data=mismatch,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with patch.object(server, "load_settings", return_value=(saved, True)):
            with self.assertRaises(HTTPError) as error:
                urlopen(bad_request, timeout=5)
        self.assertEqual(error.exception.code, 400)

    def test_options_bridge_config_http_route_is_removed(self):
        status, _ = self._options("/api/bridge-config", EXTENSION)
        self.assertEqual(status, 404)

    def test_options_extension_origin(self):
        status, headers = self._options("/api/wallet-extended", EXTENSION)
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), EXTENSION)

    def test_options_unknown_extension_rejected(self):
        status, _ = self._options("/api/wallet-balance", OTHER_EXT)
        self.assertEqual(status, 403)

    def test_unsupported_route_not_opened_to_extension(self):
        status, _ = self._options("/api/status", EXTENSION)
        self.assertEqual(status, 403)

    def test_local_monitor_origin_allowed_for_order_placement(self):
        for origin in ("http://127.0.0.1:8000", "http://localhost:8000"):
            for path in ("/api/orders/balance", "/api/orders/place", "/api/orders/placement-status"):
                status, headers = self._options(path, origin)
                self.assertEqual(status, 204, (origin, path))
                self.assertEqual(headers.get("Access-Control-Allow-Origin"), origin)

            with patch.object(
                server, "request_order_balance",
                return_value={"command_id": "test-balance", "status": "pending"},
            ), patch.object(
                server, "pair_rules",
                return_value={"price_decimals": 2, "min_base_amount": "0.1"},
            ):
                status, headers = self._post_with_headers(
                    "/api/orders/balance", origin, {"pair": "LTC-USDT"}
                )
                self.assertEqual(status, 202)
                self.assertEqual(headers.get("Access-Control-Allow-Origin"), origin)

            with patch.object(server, "bridge_command_store") as store:
                store.get.return_value = {
                    "command_id": "test-balance", "status": "pending"
                }
                status, headers = self._get_with_headers(
                    "/api/orders/placement-status?command_id=test-balance", origin
                )
                self.assertEqual(status, 200)
                self.assertEqual(headers.get("Access-Control-Allow-Origin"), origin)

        with patch.object(server, "bridge_command_store") as store:
            store.get.return_value = {
                "command_id": "local-same-origin", "status": "pending"
            }
            status, _ = self._get_without_origin_with_headers(
                "/api/orders/placement-status?command_id=local-same-origin"
            )
            self.assertEqual(status, 200)

        for origin in (OTHER_EXT, FOREIGN):
            for path in ("/api/orders/balance", "/api/orders/place", "/api/orders/placement-status"):
                status, _ = self._options(path, origin)
                self.assertEqual(status, 403, (origin, path))

    def test_invalid_payload_still_rejected(self):
        status, _ = self._post("/api/wallet-extended", EXTENSION, {"event_id": ""})
        self.assertGreaterEqual(status, 400)
        self.assertNotEqual(status, 403)
