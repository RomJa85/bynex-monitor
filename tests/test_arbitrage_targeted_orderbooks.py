import unittest
from unittest.mock import patch

import server


class ArbitrageTargetedOrderbookTests(unittest.TestCase):
    def setUp(self):
        self.execution = {
            "execution_id": "execution-1",
            "state": "placing_order",
            "current_leg": 1,
            "route_snapshot": {
                "steps": [
                    {"edge": {"pair": "USDT-BYN"}},
                    {"edge": {"pair": "LTC-USDT"}},
                    {"edge": {"pair": "LTC-BYN"}},
                ]
            },
            "legs": [
                {"leg_index": 0, "pair": "USDT-BYN", "state": "filled"},
                {"leg_index": 1, "pair": "LTC-USDT", "state": "pending", "facts": {}},
                {"leg_index": 2, "pair": "LTC-BYN", "state": "pending", "facts": {}},
            ],
        }
        self.book = {
            "bids": [{"price": "3.0", "volume": "10"}],
            "asks": [{"price": "3.1", "volume": "10"}],
        }

    def test_placement_refreshes_current_pair_and_only_stale_route_suffix(self):
        calls = []

        def refresh(pair, max_age_seconds=0):
            calls.append((pair, max_age_seconds))
            return self.book["bids"], self.book["asks"], True

        with patch.object(server, "refresh_orderbook", side_effect=refresh), \
             patch.object(server, "record_orderbook_result") as record_success:
            books = server.refresh_arbitrage_execution_orderbooks(
                self.execution, interval_seconds=15, transaction_poll_interval_seconds=0.5
            )

        self.assertEqual([item["pair"] for item in books], ["LTC-USDT", "LTC-BYN"])
        self.assertEqual(calls, [("LTC-USDT", 0), ("LTC-BYN", 0.5)])
        self.assertEqual(record_success.call_count, 2)

    def test_reconciliation_refreshes_only_pairs_after_completed_leg(self):
        execution = dict(self.execution)
        execution["state"] = "reconciling"
        execution["current_leg"] = 0
        calls = []

        def refresh(pair, max_age_seconds=0):
            calls.append((pair, max_age_seconds))
            return self.book["bids"], self.book["asks"], False

        with patch.object(server, "refresh_orderbook", side_effect=refresh):
            books = server.refresh_arbitrage_execution_orderbooks(
                execution, interval_seconds=12, transaction_poll_interval_seconds=0.5
            )

        self.assertEqual([item["pair"] for item in books], ["LTC-USDT", "LTC-BYN"])
        self.assertEqual(calls, [("LTC-USDT", 0.5), ("LTC-BYN", 0.5)])

    def test_existing_placement_intent_is_not_refreshed_or_replaced(self):
        execution = dict(self.execution)
        execution["legs"] = [dict(item) for item in self.execution["legs"]]
        execution["legs"][1]["request_id"] = "arb-place-existing"
        with patch.object(server, "refresh_orderbook") as refresh:
            books = server.refresh_arbitrage_execution_orderbooks(
                execution, interval_seconds=15
            )
        self.assertEqual(books, [])
        refresh.assert_not_called()

    def test_refresh_failure_does_not_return_stale_book_as_fresh(self):
        with patch.object(server, "refresh_orderbook", side_effect=TimeoutError("timeout")), \
             patch.object(server, "record_backend_orderbook_diagnostic"), \
             patch.object(server, "record_orderbook_result"):
            books = server.refresh_arbitrage_execution_orderbooks(
                self.execution, interval_seconds=15
            )
        self.assertEqual(books, [])


if __name__ == "__main__":
    unittest.main()
