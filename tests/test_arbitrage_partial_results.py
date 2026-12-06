import unittest
from unittest.mock import patch

import server


def order_book(pair, bids, asks):
    return {
        "pair": pair,
        "book": {
            "bids": [{"price": price, "volume": volume} for price, volume in bids],
            "asks": [{"price": price, "volume": volume} for price, volume in asks],
        },
    }


class PartialArbitrageTests(unittest.TestCase):
    def setUp(self):
        self.books = [
            order_book("USDT-BYN", [(3.0, 50), (2.99, 100)], [(3.1, 1000)]),
            order_book("LTC-BYN", [(2.8, 1000)], [(2.9, 50), (2.91, 100)]),
            order_book("LTC-USDT", [(1.1, 50), (1.09, 100)], [(1.2, 1000)]),
        ]
        self.assets = [
            {"currency": "USDT", "amount": 100.0},
            {"currency": "BYN", "amount": 200.0},
        ]

    def test_execution_consumes_multiple_depth_levels(self):
        edges = server.build_arbitrage_edges(self.books, 0.0)
        edge = next(item for item in edges if item["pair"] == "USDT-BYN" and item["side"] == "sell")
        result = server.execute_arbitrage_edge(edge, 100.0)

        self.assertIsNotNone(result)
        self.assertEqual(len(result["levels_used"]), 2)
        self.assertAlmostEqual(result["levels_used"][0]["input_amount"], 50.0)
        self.assertAlmostEqual(result["levels_used"][1]["input_amount"], 50.0)
        self.assertAlmostEqual(result["gross_output"], 50 * 3.0 + 50 * 2.99)

    def test_insufficient_total_depth_rejects_route_step(self):
        edges = server.build_arbitrage_edges(self.books, 0.0)
        edge = next(item for item in edges if item["pair"] == "USDT-BYN" and item["side"] == "sell")
        self.assertIsNone(server.execute_arbitrage_edge(edge, 1000.0))

    def test_partial_book_set_still_calculates_when_three_pairs_remain(self):
        routes = server.calculate_arbitrage_routes(
            self.books, [{"currency": "USDT", "amount": 100.0}], 0.001, 0.0
        )
        self.assertTrue(routes)
        self.assertTrue(all(len(route["steps"]) == 3 for route in routes))

    def test_multiple_starting_assets_are_calculated_and_sorted(self):
        routes = server.calculate_arbitrage_routes(self.books, self.assets, 0.001, 0.0)
        self.assertTrue(routes)
        self.assertEqual(routes, sorted(routes, key=lambda route: route["margin"], reverse=True))
        self.assertTrue({route["currency"] for route in routes}.issubset({"USDT", "BYN"}))

    def test_auto_path_uses_the_same_calculation_function(self):
        expected = server.calculate_arbitrage_routes(self.books, self.assets, 0.001, 0.0)
        config = {"arbitrage": {"enabled": True, "fee": 0.1, "min_margin": 0.0}}
        with patch.object(server, "resolve_starting_assets", return_value=self.assets):
            actual = server.run_server_arbitrage(config, self.books)
        self.assertEqual(actual, expected)

    def test_too_few_successful_books_returns_no_routes_without_exception(self):
        self.assertEqual(
            server.calculate_arbitrage_routes(self.books[:2], self.assets, 0.001, 0.0),
            [],
        )

    def test_legacy_currency_and_amount_config_remain_supported(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {"currency": "BTC", "amount": 2.5},
        })
        self.assertEqual(
            config["arbitrage"]["starting_assets"],
            [{"currency": "BTC", "amount": 2.5}],
        )

    def test_new_starting_assets_config_supports_multiple_currencies(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {
                "starting_assets": [
                    {"currency": "USD", "amount": 10},
                    {"currency": "USDT", "amount": 20},
                    {"currency": "BYN", "amount": 30},
                    {"currency": "BTC", "amount": 0.001},
                ],
            },
        })
        self.assertEqual(
            config["arbitrage"]["starting_assets"],
            [
                {"currency": "USD", "amount": 10.0},
                {"currency": "USDT", "amount": 20.0},
                {"currency": "BYN", "amount": 30.0},
                {"currency": "BTC", "amount": 0.001},
            ],
        )

    def test_orderbook_diagnostics_track_consecutive_errors_and_recovery(self):
        with patch.dict(server.monitor_metrics, {"orderbook_pairs": {}}):
            server.record_orderbook_result("LTC-USDT", False, "HTTP 502")
            server.record_orderbook_result("LTC-USDT", False, "timeout")
            failed = server.monitor_metrics["orderbook_pairs"]["LTC-USDT"]
            self.assertEqual(failed["status"], "error")
            self.assertEqual(failed["consecutive_failures"], 2)
            self.assertEqual(failed["last_error"], "timeout")

            server.record_orderbook_result("LTC-USDT", True)
            recovered = server.monitor_metrics["orderbook_pairs"]["LTC-USDT"]
            self.assertEqual(recovered["status"], "ok")
            self.assertEqual(recovered["consecutive_failures"], 0)
            self.assertIsNotNone(recovered["last_success_at"])


if __name__ == "__main__":
    unittest.main()
