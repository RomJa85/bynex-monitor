import json
import os
import tempfile
import unittest
from unittest.mock import patch

import server


class ArbitrageHistoryTests(unittest.TestCase):
    def make_edges(self):
        return [
            {
                "from": "A", "to": "B", "pair": "A-B",
                "direction": "Продажа по BID", "side": "sell", "fee": 0.001,
                "levels": [{"price": 2.0, "volume": 100.0}],
            },
            {
                "from": "B", "to": "C", "pair": "B-C",
                "direction": "Продажа по BID", "side": "sell", "fee": 0.001,
                "levels": [{"price": 3.0, "volume": 100.0}],
            },
            {
                "from": "C", "to": "A", "pair": "C-A",
                "direction": "Продажа по BID", "side": "sell", "fee": 0.001,
                "levels": [{"price": 0.1675, "volume": 100.0}],
            },
        ]

    def test_fee_is_calculated_in_received_asset(self):
        edge = {
            "from": "A", "to": "B", "pair": "A-B",
            "side": "sell", "fee": 0.01,
            "levels": [{"price": 2.0, "volume": 10.0}],
        }
        result = server.execute_arbitrage_edge(edge, 10.0)
        self.assertAlmostEqual(result["gross_output"], 20.0)
        self.assertAlmostEqual(result["fee_amount"], 0.2)
        self.assertEqual(result["fee_currency"], "B")
        self.assertAlmostEqual(result["output"], 19.8)

    def test_complete_route_below_threshold_is_returned(self):
        routes = server.find_arbitrage(self.make_edges(), "A", 10.0, 0.3)
        self.assertEqual(len(routes), 1)
        self.assertGreater(routes[0]["profit"], 0)
        self.assertLess(routes[0]["margin"], 0.3)
        self.assertFalse(routes[0]["meets_threshold"])
        self.assertEqual(
            [step["fee_currency"] for step in routes[0]["steps"]],
            ["B", "C", "A"],
        )
        self.assertTrue(all(len(step["levels_used"]) == 1 for step in routes[0]["steps"]))

    def test_history_persists_repeated_routes_and_exports_filtered_data(self):
        routes = server.find_arbitrage(self.make_edges(), "A", 10.0, 0.3)
        with tempfile.TemporaryDirectory() as directory:
            db_path = os.path.join(directory, "history.db")
            with patch.object(server, "ARBITRAGE_HISTORY_DB", db_path):
                server.init_arbitrage_history_db()
                self.assertEqual(server.save_arbitrage_routes(routes, 0.3, 7), 1)
                self.assertEqual(server.save_arbitrage_routes(routes, 0.3, 7), 1)

                page = server.get_arbitrage_history({
                    "page": ["1"], "page_size": ["10"], "criterion": ["no"]
                })
                self.assertEqual(page["total"], 2)
                self.assertEqual(len(page["items"]), 2)
                self.assertTrue(page["items"][0]["is_current"])
                self.assertFalse(page["items"][1]["is_current"])

                detail = server.get_arbitrage_history_detail(page["items"][0]["id"])
                self.assertTrue(detail["is_current"])
                stale_detail = server.get_arbitrage_history_detail(page["items"][1]["id"])
                self.assertFalse(stale_detail["is_current"])
                self.assertEqual(len(detail["route"]["steps"]), 3)
                self.assertEqual(detail["total_fees"].keys(), {"A", "B", "C"})

                content_type, exported = server.export_arbitrage_history({
                    "format": ["json"], "scope": ["filtered"], "criterion": ["no"]
                })
                self.assertTrue(content_type.startswith("application/json"))
                self.assertEqual(len(json.loads(exported)), 2)


if __name__ == "__main__":
    unittest.main()
