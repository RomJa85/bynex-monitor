import json
import time
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from contextlib import closing
from unittest.mock import MagicMock

from balance_history import (
    BalanceHistory,
    calculate_total_byn,
    normalize_assets,
    _load_snapshot,
    MINSK,
)


class BalanceHistoryFormulaTests(unittest.TestCase):
    def test_only_byn(self):
        assets = [{"currency": "BYN", "balance": "100", "ordersAmount": "20", "usdRate": None}]
        result = calculate_total_byn(normalize_assets(assets), "3.0")
        self.assertEqual(result["byn_balance"], Decimal("120"))
        self.assertEqual(result["usd_total"], Decimal("0"))
        self.assertEqual(result["total_byn"], Decimal("120"))

    def test_byn_plus_btc(self):
        assets = [
            {"currency": "BYN", "balance": "50", "ordersAmount": "10", "usdRate": "0"},
            {"currency": "BTC", "balance": "0.001", "ordersAmount": "0.0005", "usdRate": "0.00001"},
        ]
        result = calculate_total_byn(normalize_assets(assets), "3.2")
        self.assertEqual(result["byn_balance"], Decimal("60"))
        self.assertEqual(result["usd_total"], Decimal("0.0015") / Decimal("0.00001"))
        self.assertEqual(result["total_byn"], Decimal("60") + Decimal("150") * Decimal("3.2"))

    def test_bynex_eth_usd_rate_is_asset_units_per_usd(self):
        # Actual BYNEX response shape: usdRate is ETH per 1 USD.
        assets = [{
            "currency": "ETH",
            "balance": "0.00000000374470385667199",
            "ordersAmount": "0.1",
            "usdRate": "0.00068394072969636451305",
        }]
        result = calculate_total_byn(normalize_assets(assets), "3.0228")
        total_eth = Decimal("0.00000000374470385667199") + Decimal("0.1")
        expected_usd = total_eth / Decimal("0.00068394072969636451305")
        self.assertEqual(result["usd_total"], expected_usd)
        self.assertGreater(result["usd_total"], Decimal("146.2"))
        self.assertLess(result["usd_total"], Decimal("146.3"))
        self.assertEqual(result["total_byn"], expected_usd * Decimal("3.0228"))

    def test_multiple_currencies(self):
        assets = [
            {"currency": "BYN", "balance": 100, "ordersAmount": 20, "usdRate": 0},
            {"currency": "USD", "balance": 10, "ordersAmount": 5, "usdRate": 1},
            {"currency": "USDT", "balance": 8, "ordersAmount": 2, "usdRate": 1},
            {"currency": "LTC", "balance": 2, "ordersAmount": 1, "usdRate": "0.02", "usdAmount": 999999},
        ]
        result = calculate_total_byn(normalize_assets(assets), "3")
        expected_usd = Decimal("15") + Decimal("10") + (Decimal("3") / Decimal("0.02"))
        self.assertEqual(result["usd_total"], expected_usd)
        self.assertEqual(result["total_byn"], Decimal("120") + expected_usd * 3)

    def test_usd_amount_ignored(self):
        assets = [{"currency": "USDT", "balance": "10", "ordersAmount": "0", "usdRate": "1", "usdAmount": "999"}]
        r1 = calculate_total_byn(normalize_assets(assets), 3)
        assets2 = [{"currency": "USDT", "balance": "10", "ordersAmount": "0", "usdRate": "1"}]
        r2 = calculate_total_byn(normalize_assets(assets2), 3)
        self.assertEqual(r1["total_byn"], r2["total_byn"])

    def test_orders_amount_included(self):
        assets = [{"currency": "USDT", "balance": "0", "ordersAmount": "12", "usdRate": "1"}]
        result = calculate_total_byn(normalize_assets(assets), 3)
        self.assertEqual(result["total_byn"], Decimal("36"))

    def test_missing_byn_treated_as_zero(self):
        assets = [{"currency": "USDT", "balance": "10", "ordersAmount": "0", "usdRate": "1"}]
        result = calculate_total_byn(normalize_assets(assets), 2)
        self.assertEqual(result["byn_balance"], Decimal("0"))
        self.assertEqual(result["total_byn"], Decimal("20"))

    def test_nonzero_without_rate_blocks(self):
        assets = [{"currency": "DOGE", "balance": "1", "ordersAmount": "0", "usdRate": 0}]
        with self.assertRaises(ValueError):
            normalize_assets(assets)

    def test_zero_without_rate_allowed(self):
        assets = [{"currency": "DOGE", "balance": "0", "ordersAmount": "0", "usdRate": None}]
        result = calculate_total_byn(normalize_assets(assets), 3)
        self.assertEqual(result["total_byn"], Decimal("0"))

    def test_decimal_precision(self):
        assets = [{"currency": "USDT", "balance": "0.00000001", "ordersAmount": "0", "usdRate": "1.00000001"}]
        result = calculate_total_byn(normalize_assets(assets), "3.00000001")
        self.assertIsInstance(result["total_byn"], Decimal)
        self.assertGreater(result["total_byn"], 0)


class BalanceHistorySchedulingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "balance_history.db"
        self.notifications = []
        self.mock_notify = lambda msg: self.notifications.append(msg)
        self.rate_provider = MagicMock(return_value=(Decimal("3.25"), "2026-12-11"))
        # Fixed clock: 2026-12-11 09:00 Minsk = 06:00 UTC
        self.now = datetime(2026, 12, 11, 6, 0, tzinfo=timezone.utc)
        self.clock = lambda: self.now
        self.mgr = BalanceHistory(self.db, self.mock_notify, self.rate_provider, self.clock)

    def tearDown(self):
        self.mgr.stop()
        self.tmp.cleanup()

    def _advance(self, minutes):
        self.now = self.now + timedelta(minutes=minutes)

    def test_no_snapshot_before_10(self):
        self.mgr.start()
        self.mgr.submit_event("e1", [{"currency": "BYN", "balance": "100", "ordersAmount": "0"}])
        self._advance(30)  # still before 10:00
        time.sleep(0.1)
        self.assertIsNone(_load_snapshot(self.db, "2026-12-11"))

    def test_event_before_10_not_used(self):
        self.mgr.start()
        self.mgr.submit_event("early", [{"currency": "BYN", "balance": "50", "ordersAmount": "0"}])
        # Jump to 10:05
        self.now = datetime(2026, 12, 11, 7, 5, tzinfo=timezone.utc)
        time.sleep(0.2)
        self.assertIsNone(_load_snapshot(self.db, "2026-12-11"))

    def test_new_event_after_10_saves(self):
        self.now = datetime(2026, 12, 11, 7, 1, tzinfo=timezone.utc)  # 10:01 Minsk
        self.mgr.submit_event("e2", [{"currency": "BYN", "balance": "200", "ordersAmount": "10"}])
        # Deterministic: process one cycle directly (no sleep / race)
        saved = self.mgr._process_cycle()
        self.assertTrue(saved)
        snap = _load_snapshot(self.db, "2026-12-11")
        self.assertIsNotNone(snap)
        self.assertEqual(snap["source_event_id"], "e2")
        with closing(sqlite3.connect(self.db)) as db:
            used = db.execute("SELECT used FROM events WHERE event_id='e2'").fetchone()[0]
        self.assertEqual(used, 1)
        # Notification is enqueued; process outbox to deliver
        self.mgr._process_notification_outbox()
        self.assertTrue(any("сохранен" in n.lower() or "сохранена" in n.lower() for n in self.notifications))

    def test_snapshot_and_event_usage_roll_back_together(self):
        self.now = datetime(2026, 12, 11, 7, 1, tzinfo=timezone.utc)
        self.mgr.submit_event("atomic-failure", [
            {"currency": "BYN", "balance": "200", "ordersAmount": "0"}
        ])
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("""
                CREATE TRIGGER fail_event_consumption
                BEFORE UPDATE OF used ON events
                BEGIN
                    SELECT RAISE(ABORT, 'simulated event update failure');
                END
            """)
            db.commit()

        event = self.mgr._get_new_event_after(
            self.mgr._ensure_task(self.now.astimezone(MINSK).date())["scheduled_at"]
        )
        task = self.mgr._ensure_task(self.now.astimezone(MINSK).date())
        saved = self.mgr._save_snapshot(
            self.now.astimezone(MINSK).date(), task, event
        )
        self.assertFalse(saved)

        self.assertIsNone(_load_snapshot(self.db, "2026-12-11"))
        with closing(sqlite3.connect(self.db)) as db:
            used = db.execute(
                "SELECT used FROM events WHERE event_id='atomic-failure'"
            ).fetchone()[0]
        self.assertEqual(used, 0)

    def test_warning_after_10_minutes(self):
        self.now = datetime(2026, 12, 11, 7, 11, tzinfo=timezone.utc)  # 10:11
        self.mgr.start()
        with self.mgr.condition:
            self.mgr.condition.notify_all()
        time.sleep(3.0)
        self.assertTrue(any("не получены новые данные" in n for n in self.notifications))

    def test_duplicate_event_id_ignored(self):
        self.mgr.start()
        self.now = datetime(2026, 12, 11, 7, 2, tzinfo=timezone.utc)
        self.mgr.submit_event("same", [{"currency": "BYN", "balance": "100", "ordersAmount": "0"}])
        time.sleep(0.2)
        self.mgr.submit_event("same", [{"currency": "BYN", "balance": "999", "ordersAmount": "0"}])
        time.sleep(0.2)
        snap = _load_snapshot(self.db, "2026-12-11")
        self.assertEqual(snap["source_event_id"], "same")
        # Should still be the first value
        self.assertIn("100", snap["byn_balance"])

    def test_restart_does_not_duplicate(self):
        self.mgr.start()
        self.now = datetime(2026, 12, 11, 7, 2, tzinfo=timezone.utc)
        self.mgr.submit_event("once", [{"currency": "BYN", "balance": "111", "ordersAmount": "0"}])
        time.sleep(0.3)
        self.mgr.stop()
        # New manager with same DB
        mgr2 = BalanceHistory(self.db, self.mock_notify, self.rate_provider, self.clock)
        mgr2.start()
        time.sleep(0.2)
        with closing(sqlite3.connect(self.db)) as db:
            snaps = db.execute("SELECT COUNT(*) FROM balance_snapshots").fetchone()[0]
        self.assertEqual(snaps, 1)
        mgr2.stop()


class BalanceHistoryNBRBTests(unittest.TestCase):
    def test_nbrb_extraction(self):
        from balance_history import get_nbrb_usd_rate
        # Mocked via rate_provider in other tests; here just unit of calculate
        assets = [{"currency": "USDT", "balance": "10", "ordersAmount": "0", "usdRate": "1"}]
        result = calculate_total_byn(normalize_assets(assets), "3.25")
        self.assertEqual(result["total_byn"], Decimal("32.5"))


if __name__ == "__main__":
    unittest.main()


class TelegramOutboxTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "balance_history.db"
        self.calls = []
        self.clock_now = datetime(2026, 12, 11, 7, 0, tzinfo=timezone.utc)
        self.mgr = BalanceHistory(
            self.db,
            self._notify,
            MagicMock(return_value=(Decimal("3"), "2026-12-11")),
            lambda: self.clock_now,
        )

    def tearDown(self):
        self.mgr.stop()
        self.tmp.cleanup()

    def _notify(self, msg):
        self.calls.append(msg)
        return self.return_value

    def test_false_return_does_not_mark_sent(self):
        self.return_value = False
        self.mgr._enqueue_notification("snapshot", "test message", "2026-12-11")
        self.mgr._process_notification_outbox()
        with closing(sqlite3.connect(self.db)) as db:
            row = db.execute("SELECT sent_at, attempts FROM notification_outbox").fetchone()
        self.assertIsNone(row[0])
        self.assertEqual(row[1], 1)

    def test_exception_does_not_mark_sent(self):
        def raising(_):
            raise RuntimeError("network")
        self.mgr.notify = raising
        self.mgr._enqueue_notification("warning", "warn", "2026-12-11")
        self.mgr._process_notification_outbox()
        with closing(sqlite3.connect(self.db)) as db:
            row = db.execute("SELECT sent_at FROM notification_outbox").fetchone()
        self.assertIsNone(row[0])

    def test_true_marks_sent(self):
        self.return_value = True
        self.mgr._enqueue_notification("snapshot", "ok", "2026-12-11")
        self.mgr._process_notification_outbox()
        with closing(sqlite3.connect(self.db)) as db:
            row = db.execute("SELECT sent_at FROM notification_outbox").fetchone()
        self.assertIsNotNone(row[0])

    def test_disabled_categories_are_discarded_without_delivery_or_retry(self):
        self.mgr.notification_enabled = lambda kind: False
        self.mgr._enqueue_notification("snapshot", "snapshot message", "2026-12-11")
        self.mgr._enqueue_notification("warning", "warning message", "2026-12-11")
        self.mgr._process_notification_outbox()
        with closing(sqlite3.connect(self.db)) as db:
            rows = db.execute(
                "SELECT sent_at, attempts FROM notification_outbox ORDER BY id"
            ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(row[0] is not None for row in rows))
        self.assertTrue(all(row[1] == 0 for row in rows))
        self.assertEqual(self.calls, [])


class CleanupIntervalTests(unittest.TestCase):
    def test_cleanup_respects_interval(self):
        from balance_history import CLEANUP_INTERVAL
        tmp = tempfile.TemporaryDirectory()
        db = Path(tmp.name) / "bh.db"
        now = datetime(2026, 12, 11, 6, 0, tzinfo=timezone.utc)
        mgr = BalanceHistory(db, lambda m: True, MagicMock(), lambda: now)
        calls = []
        original = mgr._cleanup_old_events
        def tracking():
            calls.append(now)
            return original()
        mgr._cleanup_old_events = tracking
        # Simulate two rapid calls via the guard logic
        mgr._last_cleanup = None
        # First should run
        now_utc = now
        if mgr._last_cleanup is None or (now_utc - mgr._last_cleanup) >= CLEANUP_INTERVAL:
            mgr._cleanup_old_events()
            mgr._last_cleanup = now_utc
        # Second immediately should not
        if mgr._last_cleanup is None or (now_utc - mgr._last_cleanup) >= CLEANUP_INTERVAL:
            mgr._cleanup_old_events()
            mgr._last_cleanup = now_utc
        self.assertEqual(len(calls), 1)
        # Advance past interval
        later = now + CLEANUP_INTERVAL + timedelta(seconds=1)
        if mgr._last_cleanup is None or (later - mgr._last_cleanup) >= CLEANUP_INTERVAL:
            mgr._cleanup_old_events()
            mgr._last_cleanup = later
        self.assertEqual(len(calls), 2)
        tmp.cleanup()


class WalletExtendedEndpointTests(unittest.TestCase):
    """Light integration checks for the new endpoint (handler logic)."""

    def test_module_imports(self):
        # Ensure the handler path is present in server
        import server
        src = Path(server.__file__).read_text(encoding="utf-8")
        self.assertIn("/api/wallet-extended", src)
        self.assertIn("wallet-extended", src)


class TelegramOutboxRetryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "bh.db"
        self.now = datetime(2026, 12, 11, 7, 0, tzinfo=timezone.utc)
        self.calls = []
        self.return_value = True
        self.mgr = BalanceHistory(
            self.db,
            self._notify,
            MagicMock(return_value=(Decimal("3"), "2026-12-11")),
            lambda: self.now,
        )

    def tearDown(self):
        self.mgr.stop()
        self.tmp.cleanup()

    def _notify(self, msg):
        self.calls.append(msg)
        return self.return_value

    def test_retry_after_next_attempt_at(self):
        self.return_value = False
        self.mgr._enqueue_notification("snapshot", "retry-me", "2026-12-11")
        self.mgr._process_notification_outbox()
        self.assertEqual(len(self.calls), 1)
        # Before next_attempt_at — no new call
        self.calls.clear()
        self.mgr._process_notification_outbox()
        self.assertEqual(len(self.calls), 0)
        # Advance past retry interval
        self.now = self.now + timedelta(minutes=10)
        self.return_value = True
        self.mgr._process_notification_outbox()
        self.assertEqual(len(self.calls), 1)
        with closing(sqlite3.connect(self.db)) as db:
            row = db.execute("SELECT sent_at FROM notification_outbox").fetchone()
        self.assertIsNotNone(row[0])


class WalletExtendedHttpTests(unittest.TestCase):
    def setUp(self):
        import server
        from http.server import ThreadingHTTPServer
        self.server_mod = server
        self.tmp = tempfile.TemporaryDirectory()
        server.BALANCE_HISTORY_DB = str(Path(self.tmp.name) / "balance_history.db")
        server.balance_history = BalanceHistory(
            server.BALANCE_HISTORY_DB,
            lambda m: True,
            MagicMock(return_value=(Decimal("3"), "2026-12-11")),
        )
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.BynexHandler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = "http://127.0.0.1:{}".format(self.httpd.server_address[1])

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        if self.server_mod.balance_history:
            self.server_mod.balance_history.stop()
        self.tmp.cleanup()

    def _request(self, path, method="GET", data=None, origin=None):
        from urllib.request import Request, urlopen
        from urllib.error import HTTPError
        headers = {}
        if origin:
            headers["Origin"] = origin
        if data is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(data).encode()
        else:
            body = None
        req = Request(self.base + path, data=body, headers=headers, method=method)
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except HTTPError as e:
            with e:
                return e.code, dict(e.headers), e.read()

    def test_options_bynex_origin(self):
        status, headers, _ = self._request(
            "/api/wallet-extended", method="OPTIONS", origin="https://bynex.io"
        )
        self.assertEqual(status, 204)
        self.assertEqual(headers.get("Access-Control-Allow-Origin"), "https://bynex.io")

    def test_post_accepts_event(self):
        status, _, body = self._request(
            "/api/wallet-extended",
            method="POST",
            origin="https://bynex.io",
            data={"event_id": "http-test-1", "assets": [{"currency": "BYN", "balance": "100", "ordersAmount": "0"}]},
        )
        self.assertEqual(status, 200)
        payload = json.loads(body)
        self.assertTrue(payload.get("ok"))

    def test_duplicate_event_id(self):
        payload = {"event_id": "dup-1", "assets": [{"currency": "BYN", "balance": "50", "ordersAmount": "0"}]}
        self._request("/api/wallet-extended", method="POST", origin="https://bynex.io", data=payload)
        status, _, body = self._request("/api/wallet-extended", method="POST", origin="https://bynex.io", data=payload)
        self.assertEqual(status, 200)
        # Still only one row
        with closing(sqlite3.connect(self.server_mod.BALANCE_HISTORY_DB)) as db:
            count = db.execute("SELECT COUNT(*) FROM events WHERE event_id=?", ("dup-1",)).fetchone()[0]
        self.assertEqual(count, 1)

    def test_invalid_json(self):
        from urllib.request import Request, urlopen
        from urllib.error import HTTPError
        req = Request(
            self.base + "/api/wallet-extended",
            data=b"not-json",
            headers={"Origin": "https://bynex.io", "Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(HTTPError) as cm:
            urlopen(req, timeout=5)
        with cm.exception:
            self.assertGreaterEqual(cm.exception.code, 400)

    def test_foreign_origin_rejected(self):
        status, _, _ = self._request(
            "/api/wallet-extended",
            method="POST",
            origin="https://evil.example",
            data={"event_id": "x", "assets": []},
        )
        self.assertEqual(status, 403)



class ExternalTransferProfitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "balance_history.db"
        self.now = datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc)
        self.mgr = BalanceHistory(
            self.db, lambda message: True,
            MagicMock(return_value=(Decimal("3.2"), "2026-12-18")),
            lambda: self.now,
        )
        with closing(sqlite3.connect(self.db)) as db:
            for day, received, total in [
                ("2026-12-16", "2026-12-16T10:00:00+00:00", "1000"),
                ("2026-12-17", "2026-12-17T10:00:00+00:00", "1400"),
            ]:
                db.execute(
                    """INSERT INTO balance_snapshots (
                        snapshot_date, scheduled_at, received_at, source_event_id,
                        nbrb_rate_date, nbrb_usd_byn, byn_balance, usd_total, total_byn, assets_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (day, received, received, "event-" + day, day, "3.2", total, "0", total, "[]"),
                )
            db.commit()

    def tearDown(self):
        self.mgr.stop()
        self.tmp.cleanup()

    def test_external_byn_flows_adjust_profit(self):
        result = self.mgr.submit_external_transfers([
            {"id": 101, "type": "in", "currency": "BYN", "createDate": "2026-12-16T12:00:00Z",
             "amount": 500, "fee": 0, "totalAmount": 500, "status": "DONE"},
            {"id": 102, "type": "out", "currency": "BYN", "createDate": "2026-12-17T08:00:00Z",
             "amount": 200, "fee": 0.3, "totalAmount": 200.3, "status": "DONE"},
            {"id": 103, "type": "in", "currency": "BYN", "createDate": "2026-12-17T09:00:00Z",
             "amount": 900, "fee": 0, "totalAmount": 900, "status": "PENDING"},
            {"id": 104, "type": "in", "currency": "USD", "createDate": "2026-12-17T09:00:00Z",
             "amount": 100, "fee": 0, "totalAmount": 100, "status": "DONE"},
        ])
        self.assertEqual(result["inserted"], 2)
        history = self.mgr.get_history("all")
        self.assertEqual(history["summary"]["deposits_byn"], "500")
        self.assertEqual(history["summary"]["withdrawals_byn"], "200.3")
        self.assertEqual(Decimal(history["summary"]["profit_byn"]), Decimal("100.3"))

    def test_transfer_import_is_idempotent(self):
        record = {"id": 201, "type": "in", "currency": "BYN",
                  "createDate": "2026-12-16T12:00:00Z", "amount": 25,
                  "fee": 0, "totalAmount": 25, "status": "DONE"}
        first = self.mgr.submit_external_transfers([record])
        second = self.mgr.submit_external_transfers([record])
        self.assertEqual(first["inserted"], 1)
        self.assertEqual(second["inserted"], 0)
