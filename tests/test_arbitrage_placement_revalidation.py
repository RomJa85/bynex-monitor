import os
import tempfile
import unittest
from unittest.mock import patch

import server
from arbitrage_execution import ArbitrageExecutionStore


class ArbitragePlacementRevalidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "execution.db")
        )
        self.execution = self.store.create_execution(
            "USDT", "100",
            {"steps": [{"edge": {
                "pair": "USDT-BYN", "side": "sell",
                "from": "USDT", "to": "BYN",
            }}]},
            {"profit": "1"},
            {"arbitrage": {"fee": 0.1}},
        )
        self.execution_id = self.execution["execution_id"]
        self.store.add_leg(
            self.execution_id, 0, "USDT-BYN", "SELL", "USDT", "BYN",
            "30", "3.0",
            facts={
                "input_amount": "100",
                "balance_ready": True,
                "balance_attempt": 1,
                "balance_request_id": "balance-request-123456",
            },
        )
        self.store.set_execution_state(
            self.execution_id, "placing_order", current_leg=0
        )
        self.execution = self.store.get_execution(self.execution_id)
        self.books = [{
            "pair": "USDT-BYN",
            "book": {
                "bids": [{"price": "3.1", "volume": "100"}],
                "asks": [{"price": "3.2", "volume": "100"}],
            },
        }]
        self.settings = {
            "fee": 0.1,
            "min_margin": 0.3,
            "min_profit_by_currency": {"USDT": 0},
            "threshold_logic": "and",
        }
        self.recalculated = {
            "start_currency": "USDT",
            "end_currency": "USDT",
            "start_amount": 100,
            "profit": 1,
            "margin": 1,
            "steps": [{"edge": {"pair": "USDT-BYN"}}],
        }
        self.plan = {"legs": [{
            "pair": "USDT-BYN",
            "side": "SELL",
            "requested_amount": "32",
            "requested_price": "3.1",
            "input_amount": "100",
            "amount_currency": "USDT",
            "expected_output": "32",
            "expected_gross_output": "32",
            "forecast_step": {"price": 3.1},
        }]}

    def tearDown(self):
        self.temp.cleanup()

    def test_profitable_fresh_route_updates_limit_price_and_keeps_confirmed_balance(self):
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "recalculate_arbitrage_remaining_route", return_value=self.recalculated), \
             patch.object(server, "build_arbitrage_execution_plan", return_value=self.plan):
            result = server.revalidate_arbitrage_placement_plan(
                self.execution, 0, self.books, self.settings
            )

        leg = self.store.get_leg(self.execution_id, 0)
        self.assertTrue(result["ready"], result)
        self.assertEqual(leg["requested_price"], "3.1")
        self.assertEqual(leg["requested_amount"], "32")
        self.assertTrue(leg["facts"]["balance_ready"])
        self.assertEqual(leg["facts"]["placement_market_best_bid"], "3.1")
        self.assertEqual(leg["facts"]["forecast_limit_price"], "3.1")
        self.assertEqual(leg["facts"]["placement_market_profit"], "1")

    def test_changed_required_input_restarts_balance_precheck_before_placement(self):
        changed_plan = {"legs": [{
            **self.plan["legs"][0],
            "input_amount": "99",
        }]}
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "recalculate_arbitrage_remaining_route", return_value=self.recalculated), \
             patch.object(server, "build_arbitrage_execution_plan", return_value=changed_plan):
            result = server.revalidate_arbitrage_placement_plan(
                self.execution, 0, self.books, self.settings
            )

        leg = self.store.get_leg(self.execution_id, 0)
        execution = self.store.get_execution(self.execution_id)
        self.assertFalse(result["ready"])
        self.assertEqual(result["reason"], "placement_market_repriced_balance_recheck")
        self.assertEqual(execution["state"], "preparing_balance")
        self.assertFalse(leg["facts"]["balance_ready"])
        self.assertEqual(leg["facts"]["balance_attempt"], 2)
        self.assertEqual(leg["facts"]["balance_request_id"], "")

    def test_unprofitable_fresh_route_stops_without_calculating_profit(self):
        unprofitable = {**self.recalculated, "profit": -0.01, "margin": -0.01}
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "recalculate_arbitrage_remaining_route", return_value=unprofitable):
            result = server.revalidate_arbitrage_placement_plan(
                self.execution, 0, self.books, self.settings
            )

        self.assertEqual(result["reason"], "market_not_profitable")
        self.assertIsNone(self.store.get_active_execution())
        history = self.store.get_execution(self.execution_id)
        self.assertEqual(history["actual_result"]["profit"], None)
        self.assertEqual(history["actual_result"]["reason"], "market_not_profitable")

    def test_missing_route_pair_waits_without_placing(self):
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "recalculate_arbitrage_remaining_route") as recalculate:
            result = server.revalidate_arbitrage_placement_plan(
                self.execution, 0, [], self.settings
            )

        self.assertEqual(result["reason"], "waiting_for_fresh_orderbooks")
        recalculate.assert_not_called()
        self.assertIsNotNone(self.store.get_active_execution())


if __name__ == "__main__":
    unittest.main()
