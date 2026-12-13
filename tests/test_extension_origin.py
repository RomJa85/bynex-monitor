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

    def _get(self, path, origin):
        req = Request(self.base + path, headers={"Origin": origin}, method="GET")
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, resp.read()
        except HTTPError as exc:
            return exc.code, exc.read()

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

    def test_bridge_config_is_readable_only_by_installed_extension(self):
        status, body = self._get("/api/bridge-config", EXTENSION)
        self.assertEqual(status, 200)
        payload = json.loads(body)
        self.assertIn("revision", payload)
        self.assertIn("settings", payload)
        self.assertIn("session_activity_base_ms", payload["settings"])

        foreign_status, _ = self._get("/api/bridge-config", FOREIGN)
        self.assertEqual(foreign_status, 403)
        other_extension_status, _ = self._get("/api/bridge-config", OTHER_EXT)
        self.assertEqual(other_extension_status, 403)

    def test_bridge_config_returns_503_when_admin_settings_are_invalid(self):
        with patch.object(
            server, "load_settings", side_effect=ValueError("corrupt settings")
        ):
            status, body = self._get("/api/bridge-config", EXTENSION)
        self.assertEqual(status, 503)
        self.assertIn(b"configuration is unavailable", body.lower())

    def test_options_bridge_config_extension_origin(self):
        status, headers = self._options("/api/bridge-config", EXTENSION)
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), EXTENSION)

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

    def test_invalid_payload_still_rejected(self):
        status, _ = self._post("/api/wallet-extended", EXTENSION, {"event_id": ""})
        self.assertGreaterEqual(status, 400)
        self.assertNotEqual(status, 403)
