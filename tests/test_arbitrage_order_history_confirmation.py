import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import server
from arbitrage_execution import ArbitrageExecutionStore


class ArbitrageOrderHistoryConfirmationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "arbitrage.db")
        )
        execution = self.store.create_execution(
            "USDT", "100",
            {"steps": [{"pair": "LTC-USDT", "side": "sell"}]},
            {"profit": "1"},
            {"auto_execution_enabled": True},
        )
        self.execution_id = execution["execution_id"]
        self.order_id = "5891234567"
        self.request_id = "history-check-request-0001"
        self.store.add_leg(
            self.execution_id, 0, "LTC-USDT", "SELL",
            "LTC", "USDT", "100", "10",
        )
        self.store.record_placement_intent(
            self.execution_id, 0, self.request_id, "100", "10"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "bridge-command-1",
            order_id=self.order_id, command_state="completed",
        )
        self.store.set_execution_state(
            self.execution_id, "order_open", current_leg=0
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_completed_history_is_authoritative_when_transactions_total_99_99_percent(self):
        record = {
            "order": {
                "id": self.order_id,
                "amount": "100",
                "rest": "0",
                "executionPercent": "100",
                "currencyPair": "LTC-USDT",
                "orderType": "sellLimitOrder",
                "price": "10",
            },
            "sum": "99.99",
            "closeDate": "2026-12-28T18:00:00Z",
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "orders_state", {
                 "open": {}, "pending": {}, "closed": [],
                 "history_records": {}, "updated_at": None,
             }), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            server.process_order_history("Bynex", "completed", record)

        leg = self.store.get_leg(self.execution_id, 0)
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(leg["state"], "filled")
        self.assertEqual(
            leg["facts"]["order_history_confirmation"]["leg_state"], "filled"
        )
        self.assertEqual(execution["state"], "reconciling")

        self.store.record_transactions(
            self.execution_id, 0,
            [{"id": "tx-1", "amount": "99.99", "price": "10"}],
        )
        self.assertEqual(
            self.store.get_leg(self.execution_id, 0)["state"], "filled"
        )

    def test_newly_attached_order_requires_immediate_history_check(self):
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "admin_settings", {
                 "server": {
                     "arbitrage_no_transaction_timeout_seconds": 5,
                     "arbitrage_transaction_poll_interval_ms": 500,
                 }
             }), \
             patch.object(
                 self.store, "get_leg_fill_progress",
                 return_value={
                     "requested_amount": "100",
                     "filled_amount": "0",
                     "remaining_amount": "100",
                     "fully_filled": False,
                     "has_fills": False,
                     "activity_reference_at": None,
                 },
             ):
            state = server.get_active_arbitrage_order_polling_state()

        self.assertTrue(state["active"])
        self.assertTrue(state["history_check_required"])
        self.assertEqual(state["order_id"], self.order_id)
        self.assertEqual(state["history_from_ms"], int(
            datetime.fromisoformat(
                self.store.get_execution(self.execution_id)["created_at"].replace("Z", "+00:00")
            ).timestamp() * 1000
        ))


    def test_cancelled_leg_can_be_corrected_by_authoritative_completed_history(self):
        self.store.set_leg_state(
            self.execution_id, 0, "cancelled",
            facts={
                "close_confirmation_source": "fresh_open_order_list_provisional",
                "awaiting_order_history_confirmation": True,
            },
        )
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0,
        )
        record = {
            "order": {
                "id": self.order_id,
                "amount": "100",
                "rest": "0",
                "executionPercent": "100",
                "currencyPair": "LTC-USDT",
                "orderType": "sellLimitOrder",
                "price": "10",
            },
            "sum": "99.99",
            "closeDate": "2026-12-28T18:00:00Z",
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "orders_state", {
                 "open": {}, "pending": {}, "closed": [],
                 "history_records": {}, "updated_at": None,
             }), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            server.process_order_history("Bynex", "completed", record)

        leg = self.store.get_leg(self.execution_id, 0)
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(leg["state"], "filled")
        self.assertEqual(
            leg["facts"]["order_history_confirmation"]["category"], "completed"
        )
        self.assertEqual(execution["state"], "reconciling")

    def test_cancel_requested_leg_keeps_requesting_history_after_a_successful_empty_lookup(self):
        self.store.set_leg_state(
            self.execution_id, 0, "cancel_requested",
            facts={"arbitrage_poll_diagnostics": {
                "history_checked_at": datetime.now(timezone.utc).isoformat()
            }},
        )
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0,
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "admin_settings", {
                 "server": {
                     "arbitrage_no_transaction_timeout_seconds": 5,
                     "arbitrage_transaction_poll_interval_ms": 500,
                 }
             }):
            state = server.get_active_arbitrage_order_polling_state()

        self.assertTrue(state["history_check_required"])
        self.assertTrue(state["cancel_requested"])

    def test_timeout_waits_for_targeted_history_check_before_cancel(self):
        stale_activity = (
            datetime.now(timezone.utc) - timedelta(seconds=10)
        ).isoformat()
        recent_poll = datetime.now(timezone.utc).isoformat()
        bridge_store = type("BridgeStore", (), {
            "get_order_close_operation": lambda self, exchange, order: None
        })()
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "admin_settings", {
                 "server": {
                     "arbitrage_no_transaction_timeout_seconds": 1,
                     "arbitrage_transaction_poll_interval_ms": 500,
                 }
             }), \
             patch.object(
                 self.store, "get_leg_fill_progress",
                 return_value={
                     "requested_amount": "100",
                     "filled_amount": "99.99",
                     "remaining_amount": "0.01",
                     "fully_filled": False,
                     "has_fills": True,
                     "last_transactions_poll_at": recent_poll,
                     "activity_reference_at": stale_activity,
                 },
             ), \
             patch.object(
                 server, "request_order_close",
                 side_effect=AssertionError("cancel must wait for history"),
             ):
            result = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(
            result["reason"], "waiting_for_order_history_confirmation"
        )
        self.assertEqual(
            self.store.get_execution(self.execution_id)["state"], "order_open"
        )


if __name__ == "__main__":
    unittest.main()
