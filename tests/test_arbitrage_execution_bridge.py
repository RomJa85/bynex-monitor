import os
import tempfile
import unittest
from unittest.mock import patch

import server
from arbitrage_execution import ArbitrageExecutionStore


class ArbitrageExecutionBridgeReconciliationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "execution.db")
        )
        self.execution = self.store.create_execution(
            "USDT", "100", {"steps": [{"pair": "USDT-BYN"}]},
            {"profit": "1.0"}, {"auto_execution_enabled": True},
        )
        self.execution_id = self.execution["execution_id"]
        self.store.add_leg(
            self.execution_id, 0, "USDT-BYN", "SELL", "USDT", "BYN",
            "100", "3.00",
        )
        self.request_id = "bridge-request-id-123456"
        self.store.record_placement_intent(
            self.execution_id, 0, self.request_id, "100", "3.00"
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_confirmed_bridge_result_attaches_exchange_order_id(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "succeeded",
                result={"outcome": "confirmed", "order_id": "5852669117"},
            )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "order_open")
        self.assertEqual(execution["legs"][0]["state"], "order_open")
        self.assertEqual(execution["legs"][0]["order_id"], "5852669117")

    def test_uncertain_bridge_result_pauses_without_order_retry(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "succeeded",
                result={"outcome": "uncertain", "reason": "missing_order_id"},
            )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(execution["stop_reason"], "missing_order_id")
        self.assertEqual(execution["legs"][0]["state"], "paused")
        self.assertEqual(execution["legs"][0]["request_id"], self.request_id)
        self.assertIsNone(execution["legs"][0]["order_id"])

    def test_active_execution_transactions_are_processed_without_cancel_queue(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        transactions = [{
            "id": "tx-1", "amount": "10", "price": "3.00",
            "fee": "0.01", "feeCurrency": "BYN",
        }]
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", None), \
             patch.dict(server.orders_state, {
                 "pending": {}, "open": {}, "closed": [],
             }, clear=False):
            result = server.process_order_transactions(
                "5852669117", transactions
            )
        self.assertIsNotNone(result)
        self.assertEqual(result["id"], "5852669117")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(len(execution["legs"][0]["transactions"]), 1)
        self.assertEqual(
            execution["legs"][0]["transactions"][0]["transaction_id"], "tx-1"
        )

    def test_active_order_polling_state_exposes_current_known_order(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "admin_settings", {
                 "server": {"arbitrage_transaction_poll_interval_ms": 350}
             }):
            state = server.get_active_arbitrage_order_polling_state()
        self.assertTrue(state["active"])
        self.assertEqual(state["execution_id"], self.execution_id)
        self.assertEqual(state["order_id"], "5852669117")
        self.assertEqual(state["leg_index"], 0)
        self.assertEqual(state["poll_interval_ms"], 350)

    def test_active_order_polling_state_clamps_invalid_interval(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "admin_settings", {
                 "server": {"arbitrage_transaction_poll_interval_ms": 1}
             }):
            state = server.get_active_arbitrage_order_polling_state()
        self.assertEqual(state["poll_interval_ms"], 100)

    def test_active_order_polling_state_is_idle_without_known_order_id(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            state = server.get_active_arbitrage_order_polling_state()
        self.assertFalse(state["active"])
        self.assertEqual(state["poll_interval_ms"], 2000)

    def test_rejected_bridge_result_pauses_execution(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "failed", error="invalid_order_parameters",
            )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(execution["stop_reason"], "invalid_order_parameters")


if __name__ == "__main__":
    unittest.main()
