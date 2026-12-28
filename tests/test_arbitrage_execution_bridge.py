import json
import os
import sqlite3
import tempfile
from contextlib import closing
import unittest
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from unittest.mock import Mock, patch

import server
from arbitrage_execution import ArbitrageExecutionStore
from bridge_command_channel import BridgeCommandStore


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

    def test_manual_execution_accepts_positive_route_without_auto_thresholds(self):
        store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "manual-execution.db")
        )
        legs = []
        route_pairs = [
            ("USDT-BYN", "SELL", "USDT", "BYN"),
            ("BYN-USD", "SELL", "BYN", "USD"),
            ("USD-USDT", "SELL", "USD", "USDT"),
        ]
        for index, (pair, side, input_currency, output_currency) in enumerate(route_pairs):
            legs.append({
                "leg_index": index,
                "pair": pair,
                "side": side,
                "input_currency": input_currency,
                "output_currency": output_currency,
                "requested_amount": "10",
                "requested_price": "1.0",
                "input_amount": "10",
                "amount_currency": input_currency,
                "expected_output": "10",
                "expected_gross_output": "10",
                "forecast_step": {},
            })
        plan = {"start_currency": "USDT", "start_amount": "10", "legs": legs}
        config = {
            "arbitrage": {
                "auto_execution_enabled": False,
                "min_margin": 99,
                "min_profit_by_currency": {"USDT": 1000},
                "threshold_logic": "and",
            }
        }
        route = {"currency": "USDT", "amount": 10, "profit": 0.01, "steps": []}
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "config", config), \
             patch.object(server, "build_arbitrage_execution_plan", return_value=plan):
            created = server.persist_arbitrage_execution_plan(
                route, config, execution_mode="manual"
            )
        saved = store.get_execution(created["execution_id"])
        self.assertEqual(saved["state"], "preparing_balance")
        self.assertEqual(saved["config_snapshot"]["execution_mode"], "manual")
        self.assertEqual(len(saved["legs"]), 3)

    def test_manual_execution_rejects_zero_or_negative_profit(self):
        config = {"arbitrage": {"auto_execution_enabled": False}}
        with patch.object(server, "config", config):
            for profit in (0, -0.01, float("nan")):
                with self.subTest(profit=profit):
                    with self.assertRaisesRegex(ValueError, "прибылью больше нуля"):
                        server.persist_arbitrage_execution_plan(
                            {"currency": "USDT", "amount": 10, "profit": profit},
                            config,
                            execution_mode="manual",
                        )

    def test_arbitrage_notification_amounts_use_currency_precision(self):
        self.assertEqual(server.format_arbitrage_currency_amount("1.995012207", "USDT"), "2.00")
        self.assertEqual(server.format_arbitrage_currency_amount("1.23456", "SOL"), "1.235")
        self.assertEqual(server.format_arbitrage_currency_amount("0.123456789123", "BTC"), "0.1234567891")

    def test_force_cancel_finalizes_only_unplaced_chain_without_bridge_calls(self):
        clean_store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "force-cancel.db")
        )
        clean = clean_store.create_execution(
            "USDT", "100", {"steps": [{"pair": "USDT-BYN"}]},
            {"profit": "1.0"}, {"auto_execution_enabled": True},
        )
        clean_store.add_leg(
            clean["execution_id"], 0, "USDT-BYN", "SELL",
            "USDT", "BYN", "100", "3.00",
        )
        bridge_store = Mock()
        with patch.object(server, "arbitrage_execution_store", clean_store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.request_arbitrage_chain_force_cancel(clean["execution_id"])
        self.assertEqual(result["state"], "cancelled")
        self.assertIsNone(clean_store.get_active_execution())
        bridge_store.enqueue_order_cancel.assert_not_called()
        bridge_store.get_order_close_operation.assert_not_called()

    def test_force_cancel_refuses_chain_with_placement_intent(self):
        bridge_store = Mock()
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            with self.assertRaisesRegex(ValueError, "намерение размещения"):
                server.request_arbitrage_chain_force_cancel(self.execution_id)
        self.assertIsNotNone(self.store.get_active_execution())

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

    def test_active_order_polling_endpoint_is_read_only(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_execution_state(
            self.execution_id, "order_open", current_leg=0
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", Mock()) as bridge_store, \
             patch.object(
                 self.store, "get_leg_fill_progress",
                 return_value={
                     "requested_amount": "100",
                     "filled_amount": "0",
                     "remaining_amount": "100",
                 },
             ), \
             patch.object(
                 server, "request_order_close",
                 side_effect=AssertionError("poll endpoint must not cancel"),
             ):
            state = server.get_active_arbitrage_order_polling_state()

        self.assertTrue(state["active"])
        self.assertFalse(state["cancel_requested"])
        self.assertEqual(state["execution_state"], "order_open")
        self.assertEqual(state["requested_amount"], "100")
        self.assertEqual(state["filled_amount"], "0")
        self.assertEqual(state["remaining_amount"], "100")
        self.assertEqual(
            self.store.get_execution(self.execution_id)["state"], "order_open"
        )
        bridge_store.get_order_close_operation.assert_not_called()

    def test_active_order_polling_endpoint_exposes_existing_cancel_operation(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0
        )
        bridge_store = Mock()
        operation = {"state": "awaiting_verification", "source": "arbitrage"}
        bridge_store.get_order_close_operation.return_value = operation
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            state = server.get_active_arbitrage_order_polling_state()

        self.assertTrue(state["cancel_requested"])
        self.assertEqual(state["cancel_operation"], operation)
        bridge_store.get_order_close_operation.assert_called_once_with(
            "Bynex", "5852669117"
        )

    def test_inactivity_timeout_requests_remainder_cancel_once(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_execution_state(
            self.execution_id, "order_open", current_leg=0
        )
        stale_time = (
            datetime.now(timezone.utc) - timedelta(seconds=12)
        ).isoformat()
        recent_poll = datetime.now(timezone.utc).isoformat()
        self.store.set_leg_state(
            self.execution_id, 0, "order_open",
            facts={"arbitrage_poll_diagnostics": {"history_checked_at": recent_poll}},
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "queued", "source": "arbitrage",
            "order_id": "5852669117",
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(
                 self.store, "get_leg_fill_progress",
                 return_value={
                     "filled_amount": "20", "remaining_amount": "80",
                     "fully_filled": False, "activity_reference_at": stale_time,
                     "last_transactions_poll_at": recent_poll,
                 },
             ), \
             patch.object(
                 server, "request_order_close",
                 return_value={"created": True, "operation": {"state": "queued"}},
             ) as request_cancel, \
             patch.object(server, "admin_settings", {
                 "server": {
                     "arbitrage_no_transaction_timeout_seconds": 5,
                     "arbitrage_transaction_poll_interval_ms": 300,
                 }
             }):
            first = server.advance_arbitrage_inactivity_timeout()
            second = server.advance_arbitrage_inactivity_timeout()

        request_cancel.assert_called_once_with(
            "Bynex", "5852669117", source="arbitrage"
        )
        self.assertEqual(first["reason"], "remainder_cancel_queued")
        self.assertEqual(second["reason"], "waiting_for_remainder_cancel")
        self.assertEqual(
            self.store.get_execution(self.execution_id)["legs"][0]["state"],
            "cancel_requested",
        )


    def test_open_order_absence_does_not_finalize_arbitrage_leg_without_history(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0,
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "awaiting_verification",
            "source": "arbitrage",
            "order_id": "5852669117",
        }
        bridge_store.update_order_close_state.return_value = True
        state = {
            "open": {}, "pending": {}, "closed": [],
            "history_records": {}, "updated_at": None,
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "orders_state", state), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            result = server.process_order_transactions(
                "5852669117", [], open_order_absent=True
            )

        self.assertTrue(result["close_confirmed"])
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")
        self.assertTrue(
            execution["legs"][0]["facts"]["awaiting_order_history_confirmation"]
        )

    def test_rejected_remainder_cancel_pauses_execution(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "rejected", "source": "arbitrage",
        }
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            state = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(state["reason"], "remainder_cancel_rejected")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(execution["legs"][0]["state"], "paused")

    def test_rejected_cancel_is_resolved_when_transactions_show_full_fill(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "rejected", "source": "arbitrage",
        }
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(
                 self.store, "get_leg_fill_progress",
                 return_value={"fully_filled": True, "filled_amount": "100"},
             ):
            state = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(state["reason"], "order_filled_before_cancel")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "reconciling")
        self.assertEqual(execution["legs"][0]["state"], "filled")

    def test_user_cancel_requeues_expired_unacknowledged_funding_cancel(self):
        self.store.set_leg_state(
            self.execution_id, 0, "pending",
            facts={"balance_cancel_order_id": "5884520321"},
        )
        self.store.set_execution_state(
            self.execution_id, "cancel_requested",
            reason="user_cancel_requested", current_leg=0,
        )
        bridge_store = BridgeCommandStore(
            os.path.join(self.temp.name, "bridge.db")
        )
        first = bridge_store.enqueue_order_cancel(
            "Bynex", "5884520321", "arbitrage"
        )
        old_id = first["operation"]["command_id"]
        connection = sqlite3.connect(bridge_store.database_path)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (old_id,),
            )
            connection.commit()
        finally:
            connection.close()
        bridge_store.pending()
        self.assertEqual(
            bridge_store.get_order_close_operation("Bynex", "5884520321")["state"],
            "retryable",
        )

        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_cancellation()

        self.assertTrue(result["advanced"])
        self.assertEqual(result["reason"], "funding_cancel_requeued")
        operation = bridge_store.get_order_close_operation("Bynex", "5884520321")
        self.assertEqual(operation["state"], "queued")
        self.assertNotEqual(operation["command_id"], old_id)
        self.assertEqual(bridge_store.get(old_id)["status"], "expired")
        self.assertEqual(bridge_store.pending()[0]["command_id"], operation["command_id"])

    def test_user_cancel_requeues_expired_unacknowledged_active_order_cancel(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancel_requested",
            reason="user_cancel_requested", current_leg=0,
        )
        bridge_store = BridgeCommandStore(
            os.path.join(self.temp.name, "bridge.db")
        )
        first = bridge_store.enqueue_order_cancel(
            "Bynex", "5852669117", "arbitrage"
        )
        old_id = first["operation"]["command_id"]
        connection = sqlite3.connect(bridge_store.database_path)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (old_id,),
            )
            connection.commit()
        finally:
            connection.close()
        bridge_store.pending()

        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_cancellation()

        self.assertTrue(result["advanced"])
        self.assertEqual(result["reason"], "active_order_cancel_queued")
        operation = bridge_store.get_order_close_operation("Bynex", "5852669117")
        self.assertEqual(operation["state"], "queued")
        self.assertNotEqual(operation["command_id"], old_id)
        self.assertEqual(bridge_store.get(old_id)["status"], "expired")

    def test_arbitrage_cancel_confirmation_keeps_partial_transactions(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0,
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "awaiting_verification", "source": "arbitrage",
        }
        bridge_store.update_order_close_state.return_value = True
        storage_key = server.order_storage_key("Bynex", "5852669117")
        transactions = [{
            "id": "tx-final-1", "amount": "20", "price": "3.00",
            "fee": "0.01", "feeCurrency": "BYN",
        }]
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "pending": {},
                 "open": {},
                 "closed": [],
             }, clear=False):
            result = server.process_order_transactions(
                "5852669117", transactions, open_order_absent=True
            )

        self.assertTrue(result["close_confirmed"])
        self.assertEqual(result["executed_amount"], "20")
        self.assertEqual(result["remaining_amount"], "80")
        self.assertEqual(
            result["final_status"], "Ожидает подтверждения истории BYNEX"
        )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")
        self.assertEqual(len(execution["legs"][0]["transactions"]), 1)

    def test_arbitrage_cancel_does_not_depend_on_cached_open_order(self):
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True,
            "operation": {"state": "queued", "source": "arbitrage"},
        }
        with patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "open": {}, "pending": {},
             }, clear=False):
            result = server.request_order_close(
                "Bynex", "5852669117", source="arbitrage"
            )

        self.assertTrue(result["created"])
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "5852669117", "arbitrage"
        )

    def test_cancelled_order_without_fills_finalizes_chain_as_failure(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "awaiting_verification", "source": "arbitrage",
        }
        bridge_store.update_order_close_state.return_value = True
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "pending": {}, "open": {}, "closed": [],
             }, clear=False):
            result = server.process_order_transactions(
                "5852669117", [], open_order_absent=True
            )

        self.assertTrue(result["close_confirmed"])
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")
        self.assertTrue(
            execution["legs"][0]["facts"]["awaiting_order_history_confirmation"]
        )

        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.dict(server.orders_state, {
                 "open": {}, "pending": {}, "closed": [],
                 "history_records": {}, "updated_at": None,
             }, clear=False), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            server.process_order_history("Bynex", "canceled", {
                "order": {
                    "id": "5852669117", "amount": "100", "rest": "100",
                    "executionPercent": "0", "currencyPair": "USDT-BYN",
                    "orderType": "sellLimitOrder", "price": "3.00",
                },
                "sum": "0", "closeDate": "2026-12-28T18:00:00Z",
            })

        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "failed")
        self.assertEqual(execution["result_status"], "Неуспех")
        self.assertEqual(execution["stop_reason"], "order_cancelled_without_fills")
        self.assertEqual(execution["actual_result"], {})

    def test_cancel_intent_recovers_missing_bridge_operation(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(
                 server, "request_order_close",
                 return_value={"created": True, "operation": {"state": "queued"}},
             ) as request_cancel:
            state = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(state["reason"], "remainder_cancel_requeued")
        request_cancel.assert_called_once_with(
            "Bynex", "5852669117", source="arbitrage"
        )

    def test_restart_recovers_cancelled_leg_without_fills(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669117", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancelled")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="no_new_transactions_timeout", current_leg=0
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", Mock()):
            state = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(state["reason"], "waiting_for_order_history_confirmation")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(execution["stop_reason"], "awaiting_order_history_confirmation")

        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.dict(server.orders_state, {
                 "open": {}, "pending": {}, "closed": [],
                 "history_records": {}, "updated_at": None,
             }, clear=False), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            server.process_order_history("Bynex", "canceled", {
                "order": {
                    "id": "5852669117", "amount": "100", "rest": "100",
                    "executionPercent": "0", "currencyPair": "USDT-BYN",
                    "orderType": "sellLimitOrder", "price": "3.00",
                },
                "sum": "0", "closeDate": "2026-12-28T18:00:00Z",
            })

        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "failed")
        self.assertEqual(execution["stop_reason"], "order_cancelled_without_fills")

    def make_persistable_route(self):
        return {
            "currency": "USDT", "amount": 11, "profit": 1, "margin": 9,
            "steps": [
                {
                    "edge": {"from": "USDT", "to": "BYN", "pair": "USDT-BYN", "side": "sell"},
                    "in": 11, "out": 33.49, "gross_output": 33.49,
                    "levels_used": [{"price": 3.04, "input_amount": 11, "gross_output": 33.44}],
                },
                {
                    "edge": {"from": "BYN", "to": "LTC", "pair": "LTC-BYN", "side": "buy"},
                    "in": 33.49, "out": 0.1075, "gross_output": 0.1076,
                    "levels_used": [{"price": 311, "input_amount": 33.49, "gross_output": 0.1076}],
                },
                {
                    "edge": {"from": "LTC", "to": "USDT", "pair": "LTC-USDT", "side": "sell"},
                    "in": 0.1076, "out": 10.6, "gross_output": 10.7,
                    "levels_used": [{"price": 99, "input_amount": 0.1076, "gross_output": 10.6524}],
                },
            ],
        }

    def test_persist_arbitrage_execution_plan_creates_three_durable_legs(self):
        plan_store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "plan-execution.db")
        )
        with patch.object(server, "arbitrage_execution_store", plan_store):
            execution = server.persist_arbitrage_execution_plan(
                self.make_persistable_route(),
                {"arbitrage": {"auto_execution_enabled": True}, "revision": 12},
            )

        self.assertEqual(execution["state"], "preparing_balance")
        self.assertEqual(execution["current_leg"], 0)
        self.assertEqual(execution["start_currency"], "USDT")
        self.assertEqual(len(execution["legs"]), 3)
        self.assertEqual(execution["legs"][0]["requested_price"], "3.04")
        self.assertEqual(execution["legs"][1]["side"], "BUY")
        self.assertEqual(
            execution["legs"][1]["facts"]["amount_currency"], "BYN"
        )
        self.assertEqual(
            execution["forecast"]["steps"][0]["edge"]["pair"],
            "USDT-BYN",
        )

    def test_persist_rechecks_live_auto_execution_switch(self):
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "config", {
                 "arbitrage": {"auto_execution_enabled": False},
                 "revision": 13,
             }):
            with self.assertRaisesRegex(ValueError, "выключено"):
                server.persist_arbitrage_execution_plan(
                    self.make_persistable_route(),
                    {"arbitrage": {"auto_execution_enabled": True}, "revision": 12},
                )

    def test_persist_arbitrage_execution_plan_requires_explicit_enable(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            with self.assertRaisesRegex(ValueError, "выключено"):
                server.persist_arbitrage_execution_plan(
                    self.make_persistable_route(),
                    {"arbitrage": {"auto_execution_enabled": False}},
                )

    def test_persist_arbitrage_execution_plan_enforces_profit_thresholds(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            with self.assertRaisesRegex(ValueError, "условиям автоисполнения"):
                server.persist_arbitrage_execution_plan(
                    self.make_persistable_route(),
                    {"arbitrage": {
                        "auto_execution_enabled": True,
                        "min_margin": 0.3,
                        "min_profit_by_currency": {"USDT": 2},
                        "threshold_logic": "and",
                    }},
                )

    def make_preparing_execution(self):
        store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "balance-preparation.db")
        )
        with patch.object(server, "arbitrage_execution_store", store):
            execution = server.persist_arbitrage_execution_plan(
                self.make_persistable_route(),
                {"arbitrage": {"auto_execution_enabled": True}},
            )
        return store, execution

    def make_placement_ready_execution(self):
        store, execution = self.make_preparing_execution()
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={"balance_ready": True},
        )
        store.set_execution_state(
            execution["execution_id"], "placing_order", current_leg=0
        )
        return store, store.get_execution(execution["execution_id"])

    def prepare_first_leg_fill(self, amount="11", partial=False):
        store, execution = self.make_preparing_execution()
        store.record_placement_intent(
            execution["execution_id"], 0,
            "arb-first-leg-request-123456",
            "11", "3.04",
        )
        store.attach_placement_result(
            execution["execution_id"], 0,
            "arb-first-leg-request-123456", "5852669220",
        )
        store.record_transactions(execution["execution_id"], 0, [{
            "id": "tx-first-leg-fill",
            "amount": amount,
            "price": "3.04",
            "fee": "0.1",
            "feeCurrency": "BYN",
        }])
        if partial:
            store.set_leg_state(
                execution["execution_id"], 0, "partially_filled_cancelled"
            )
            store.set_execution_state(
                execution["execution_id"], "reconciling", current_leg=0
            )
        else:
            store.set_execution_state(
                execution["execution_id"], "order_open", current_leg=0
            )
        return store, store.get_execution(execution["execution_id"])

    def make_remaining_route_books(self, final_bid="400"):
        return [
            {"pair": "LTC-BYN", "book": {
                "bids": [{"price": 300, "volume": 10}],
                "asks": [{"price": 311, "volume": 10}],
            }},
            {"pair": "LTC-USDT", "book": {
                "bids": [{"price": float(final_bid), "volume": 10}],
                "asks": [{"price": 410, "volume": 10}],
            }},
        ]

    def test_paused_fill_reconciliation_recovers_from_persisted_transactions(self):
        store, execution = self.make_preparing_execution()
        store.record_placement_intent(
            execution["execution_id"], 0,
            "arb-recovery-request-123456",
            "11", "3.04",
        )
        store.attach_placement_result(
            execution["execution_id"], 0,
            "arb-recovery-request-123456", "5885079473",
        )
        store.record_transactions(execution["execution_id"], 0, [{
            "id": "tx-recovery-fill",
            "amount": "11",
            "price": "3.04",
            "fee": "0.1",
            "feeCurrency": None,
            "totalWithoutFee": "33.44",
            "totalWithFee": "33.34",
        }])
        store.set_execution_state(
            execution["execution_id"], "paused",
            reason="actual_fill_reconciliation_failed", current_leg=0,
        )

        with patch.object(server, "arbitrage_execution_store", store):
            result = server.advance_arbitrage_after_fill(
                self.make_remaining_route_books(),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "next_leg_prepared")
        self.assertEqual(current["state"], "preparing_balance")
        self.assertEqual(current["current_leg"], 1)
        self.assertEqual(
            current["legs"][0]["facts"]["actual_net_output"], "33.34"
        )
        self.assertEqual(
            current["legs"][0]["facts"]["actual_fee_currency_inferences"], [{
                "transaction_id": "tx-recovery-fill",
                "currency": "BYN",
                "basis": "pair_quote_and_matching_transaction_totals",
            }],
        )
        self.assertFalse(current["legs"][1]["facts"]["balance_ready"])

    def test_full_fill_reprices_remaining_legs_from_actual_output(self):
        store, execution = self.prepare_first_leg_fill()
        with patch.object(server, "arbitrage_execution_store", store):
            result = server.advance_arbitrage_after_fill(
                self.make_remaining_route_books(),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "next_leg_prepared")
        self.assertEqual(current["state"], "preparing_balance")
        self.assertEqual(current["current_leg"], 1)
        self.assertEqual(current["legs"][0]["facts"]["actual_net_output"], "33.34")
        self.assertEqual(current["legs"][0]["facts"]["cost_basis_start_currency"], "11")
        self.assertEqual(current["legs"][1]["facts"]["balance_ready"], False)
        self.assertGreater(
            Decimal(current["legs"][1]["requested_amount"]), Decimal("0.1")
        )

    def test_partial_fill_continues_with_actual_net_output_and_proportional_cost_basis(self):
        store, execution = self.prepare_first_leg_fill("10.5", partial=True)
        with patch.object(server, "arbitrage_execution_store", store):
            result = server.advance_arbitrage_after_fill(
                self.make_remaining_route_books(),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "next_leg_prepared")
        self.assertEqual(current["current_leg"], 1)
        self.assertEqual(current["legs"][0]["state"], "partially_filled_cancelled")
        self.assertEqual(current["legs"][0]["facts"]["actual_input_spent"], "10.5")
        self.assertEqual(current["legs"][0]["facts"]["cost_basis_start_currency"], "10.5")
        self.assertEqual(Decimal(current["legs"][0]["facts"]["actual_net_output"]), Decimal("31.82"))
        self.assertEqual(current["legs"][0]["facts"]["unspent_input_amount"], "0.5")
        self.assertEqual(current["legs"][0]["facts"]["unspent_input_currency"], "USDT")

    def make_full_route_books(self, final_bid="400"):
        return [
            {"pair": "USDT-BYN", "book": {
                "bids": [{"price": 3.04, "volume": 100}],
                "asks": [{"price": 3.05, "volume": 100}],
            }},
            {"pair": "LTC-BYN", "book": {
                "bids": [{"price": 300, "volume": 10}],
                "asks": [{"price": 311, "volume": 10}],
            }},
            {"pair": "LTC-USDT", "book": {
                "bids": [{"price": float(final_bid), "volume": 10}],
                "asks": [{"price": 410, "volume": 10}],
            }},
        ]

    def test_resume_reprices_remaining_route_and_requires_profitability(self):
        store, execution = self.make_preparing_execution()
        store.set_leg_state(
            execution["execution_id"], 0, "paused",
            facts={"balance_check_error": "temporary"},
        )
        store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_failed", current_leg=0,
        )
        with patch.object(server, "arbitrage_execution_store", store):
            request = server.request_arbitrage_chain_resume(
                execution["execution_id"]
            )
            result = server.advance_arbitrage_resume(
                self.make_full_route_books(),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertTrue(request["accepted"])
        self.assertEqual(result["reason"], "resumed_after_profitable_recalculation")
        self.assertEqual(current["state"], "preparing_balance")
        self.assertEqual(current["current_leg"], 0)
        self.assertEqual(current["legs"][0]["state"], "pending")
        self.assertEqual(current["legs"][0]["facts"]["balance_ready"], False)

    def test_resume_after_reconciled_leg_reprices_only_remaining_steps(self):
        store, execution = self.make_preparing_execution()
        store.set_leg_state(
            execution["execution_id"], 0, "filled",
            facts={
                "actual_flow_reconciled": True,
                "actual_net_output": "33.34",
                "cost_basis_start_currency": "11",
            },
        )
        store.set_leg_state(
            execution["execution_id"], 1, "paused",
            facts={"balance_check_error": "temporary"},
        )
        store.set_execution_state(
            execution["execution_id"], "paused",
            reason="remaining_leg_plan_update_failed", current_leg=0,
        )
        with patch.object(server, "arbitrage_execution_store", store):
            request = server.request_arbitrage_chain_resume(
                execution["execution_id"]
            )
            result = server.advance_arbitrage_resume(
                self.make_remaining_route_books(),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertTrue(request["accepted"])
        self.assertEqual(current["current_leg"], 1)
        self.assertEqual(result["reason"], "resumed_after_profitable_recalculation")
        self.assertEqual(current["state"], "preparing_balance")
        self.assertEqual(current["legs"][1]["state"], "pending")

    def test_resume_stops_without_profit_when_fresh_route_is_unprofitable(self):
        store, execution = self.make_preparing_execution()
        store.set_leg_state(execution["execution_id"], 0, "paused")
        store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_failed", current_leg=0,
        )
        with patch.object(server, "arbitrage_execution_store", store):
            server.request_arbitrage_chain_resume(execution["execution_id"])
            result = server.advance_arbitrage_resume(
                self.make_full_route_books(final_bid="100"),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "resume_route_not_profitable")
        self.assertEqual(current["state"], "failed")
        self.assertIsNone(current["actual_result"]["profit"])

    def test_resume_is_rejected_when_placement_outcome_may_be_unknown(self):
        store, execution = self.make_preparing_execution()
        store.record_placement_intent(
            execution["execution_id"], 0,
            "arb-resume-uncertain-request-123", "11", "3.04",
        )
        store.set_leg_state(
            execution["execution_id"], 0, "paused",
        )
        store.set_execution_state(
            execution["execution_id"], "paused",
            reason="placement_result_uncertain", current_leg=0,
        )
        with patch.object(server, "arbitrage_execution_store", store):
            with self.assertRaisesRegex(ValueError, "безопасно возобновить"):
                server.request_arbitrage_chain_resume(execution["execution_id"])

    def make_open_execution_for_timeout(self, partial_amount=None, age_seconds=10):
        store, execution = self.make_preparing_execution()
        store.record_placement_intent(
            execution["execution_id"], 0,
            "arb-timeout-order-request-123",
            "11", "3.04",
        )
        store.attach_placement_result(
            execution["execution_id"], 0,
            "arb-timeout-order-request-123", "5852669240",
            command_state="completed",
        )
        if partial_amount is not None:
            store.record_transactions(execution["execution_id"], 0, [{
                "id": "tx-timeout-partial",
                "amount": str(partial_amount),
                "price": "3.04",
                "fee": "0",
                "feeCurrency": None,
            }])
        old_time = (
            datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
        ).isoformat()
        with closing(sqlite3.connect(store.database_path)) as connection:
            if partial_amount is None:
                connection.execute(
                    "UPDATE arbitrage_execution_legs SET placed_at = ? WHERE execution_id = ? AND leg_index = 0",
                    (old_time, execution["execution_id"]),
                )
            else:
                connection.execute(
                    "UPDATE arbitrage_execution_transactions SET received_at = ? WHERE execution_id = ? AND leg_index = 0",
                    (old_time, execution["execution_id"]),
                )
            connection.commit()
        current_leg = store.get_leg(execution["execution_id"], 0)
        store.set_leg_state(
            execution["execution_id"], 0, current_leg["state"],
            facts={
                "last_transactions_poll_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        store.set_execution_state(
            execution["execution_id"], "order_open", current_leg=0
        )
        return store, store.get_execution(execution["execution_id"])

    def test_empty_successful_transaction_poll_updates_poll_freshness(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669241", command_state="completed",
        )
        self.store.set_execution_state(
            self.execution_id, "order_open", current_leg=0
        )
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", None), \
             patch.dict(server.orders_state, {
                 "pending": {}, "open": {}, "closed": [],
             }, clear=False):
            result = server.process_order_transactions(
                "5852669241", [], open_order_absent=False
            )

        progress = self.store.get_leg_fill_progress(self.execution_id, 0)
        self.assertIsNotNone(progress["last_transactions_poll_at"])
        self.assertEqual(progress["filled_amount"], "0")

    def test_no_fill_timeout_cancels_open_order_after_five_seconds(self):
        store, execution = self.make_open_execution_for_timeout(age_seconds=8)
        store.set_leg_state(
            execution["execution_id"], 0, "order_open",
            facts={"arbitrage_poll_diagnostics": {
                "history_checked_at": datetime.now(timezone.utc).isoformat()
            }},
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "admin_settings", {
                 "server": {"arbitrage_no_transaction_timeout_seconds": 5},
             }):
            result = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(result["reason"], "remainder_cancel_queued")
        current = store.get_execution(execution["execution_id"])
        self.assertEqual(current["state"], "cancelling_remainder")
        self.assertEqual(current["stop_reason"], "no_new_transactions_timeout")
        self.assertEqual(current["legs"][0]["state"], "cancel_requested")
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "5852669240", "arbitrage"
        )

    def test_partial_fill_timeout_uses_last_new_transaction_timestamp(self):
        store, execution = self.make_open_execution_for_timeout(
            partial_amount="5", age_seconds=8
        )
        store.set_leg_state(
            execution["execution_id"], 0, "order_open",
            facts={"arbitrage_poll_diagnostics": {
                "history_checked_at": datetime.now(timezone.utc).isoformat()
            }},
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "admin_settings", {
                 "server": {"arbitrage_no_transaction_timeout_seconds": 5},
             }):
            result = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(result["reason"], "remainder_cancel_queued")
        current = store.get_execution(execution["execution_id"])
        self.assertEqual(current["legs"][0]["state"], "cancel_requested")
        self.assertEqual(
            current["legs"][0]["facts"]["cancel_reason"],
            "no_new_transactions_timeout",
        )

    def test_inactivity_timeout_waits_when_successful_transaction_poll_is_stale(self):
        store, execution = self.make_open_execution_for_timeout(age_seconds=10)
        old_poll = (
            datetime.now(timezone.utc) - timedelta(seconds=10)
        ).isoformat()
        store.set_leg_state(
            execution["execution_id"], 0, "order_open",
            facts={"last_transactions_poll_at": old_poll},
        )
        bridge_store = Mock()
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "admin_settings", {
                 "server": {
                     "arbitrage_no_transaction_timeout_seconds": 5,
                     "arbitrage_transaction_poll_interval_ms": 500,
                 },
             }):
            result = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(
            result["reason"], "waiting_for_successful_transaction_poll"
        )
        self.assertEqual(
            store.get_execution(execution["execution_id"])["state"],
            "order_open",
        )
        bridge_store.enqueue_order_cancel.assert_not_called()

    def test_full_fill_is_not_cancelled_by_inactivity_timeout(self):
        store, execution = self.make_open_execution_for_timeout(
            partial_amount="11", age_seconds=8
        )
        # The helper recorded the amount as a full fill and therefore the
        # active execution remains order_open until the monitor advances it.
        bridge_store = Mock()
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "admin_settings", {
                 "server": {"arbitrage_no_transaction_timeout_seconds": 5},
             }):
            result = server.advance_arbitrage_inactivity_timeout()

        self.assertEqual(result["reason"], "order_fully_filled")
        bridge_store.enqueue_order_cancel.assert_not_called()

    def test_final_leg_completion_records_actual_profit_and_fee_currencies(self):
        store, execution = self.make_preparing_execution()
        store.record_placement_intent(
            execution["execution_id"], 2,
            "arb-final-leg-request-123456",
            "0.1076", "99",
        )
        store.attach_placement_result(
            execution["execution_id"], 2,
            "arb-final-leg-request-123456", "5852669222",
        )
        store.record_transactions(execution["execution_id"], 2, [{
            "id": "tx-final-leg",
            "amount": "0.1069",
            "price": "400",
            "fee": "0.01",
            "feeCurrency": "USDT",
        }])
        store.set_leg_state(
            execution["execution_id"], 0, "filled",
            facts={
                "actual_fees": {"BYN": "0.1"},
                "actual_net_output": "33.34",
                "cost_basis_start_currency": "11",
            },
        )
        store.set_leg_state(
            execution["execution_id"], 1, "filled",
            facts={
                "actual_fees": {"LTC": "0.0001"},
                "actual_net_output": "0.1069",
                "cost_basis_start_currency": "11",
            },
        )
        store.set_leg_state(
            execution["execution_id"], 2, "partially_filled_cancelled",
            facts={"actual_fees": {"USDT": "0.01"}},
        )
        store.set_execution_state(
            execution["execution_id"], "reconciling", current_leg=2
        )

        with patch.object(server, "arbitrage_execution_store", store):
            result = server.advance_arbitrage_after_fill(
                [], {"fee": 0.1}
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "execution_completed")
        self.assertEqual(current["state"], "succeeded")
        self.assertEqual(current["actual_result"]["spent_start_amount"], "11")
        self.assertEqual(current["actual_result"]["final_start_currency_amount"], "42.7500")
        self.assertEqual(current["actual_result"]["unspent_start_currency_amount"], "0")
        self.assertEqual(current["actual_result"]["ending_start_currency_balance"], "42.7500")
        self.assertEqual(current["actual_result"]["profit"], "31.7500")
        self.assertEqual(current["actual_result"]["profit_scope"], "full_start_currency_cycle")
        self.assertEqual(
            current["actual_result"]["fees"],
            {"BYN": "0.1", "LTC": "0.0001", "USDT": "0.01"},
        )
        self.assertEqual(
            current["legs"][2]["state"], "partially_filled_cancelled"
        )

    def test_unprofitable_remaining_route_stops_without_calculating_profit(self):
        store, execution = self.prepare_first_leg_fill()
        with patch.object(server, "arbitrage_execution_store", store):
            result = server.advance_arbitrage_after_fill(
                self.make_remaining_route_books(final_bid="100"),
                {"fee": 0.1, "min_margin": 0.3,
                 "min_profit_by_currency": {"USDT": 0}, "threshold_logic": "and"},
            )

        current = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "market_not_profitable")
        self.assertEqual(current["state"], "failed")
        self.assertEqual(current["stop_reason"], "market_not_profitable")
        self.assertIsNone(current["actual_result"]["profit"])

    def test_placement_controller_persists_intent_and_queues_once(self):
        store, execution = self.make_placement_ready_execution()
        bridge_store = Mock()
        bridge_store.get.return_value = None
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(
                 server, "request_order_placement",
                 return_value={
                     "created": True, "command_id": "arb-place-command",
                     "status": "queued",
                 },
             ) as place:
            first = server.advance_arbitrage_placement()
            bridge_store.get.return_value = {"status": "queued"}
            second = server.advance_arbitrage_placement()

        leg = store.get_execution(execution["execution_id"])["legs"][0]
        self.assertEqual(first["reason"], "placement_queued")
        self.assertEqual(second["reason"], "waiting_for_placement_result")
        self.assertEqual(leg["state"], "placement_queued")
        self.assertEqual(leg["request_id"], first["request_id"])
        place.assert_called_once_with(
            "USDT-BYN", "SELL", "3.04", "11",
            first["request_id"], source="server_trigger",
        )

    def test_missing_bridge_record_after_persisted_enqueue_attempt_is_not_retried(self):
        store, execution = self.make_placement_ready_execution()
        request_id = "arb-place-attempted-but-missing-123"
        store.record_placement_intent(
            execution["execution_id"], 0, request_id, "11", "3.04"
        )
        store.set_leg_state(
            execution["execution_id"], 0, "placement_intent",
            facts={
                "balance_ready": True,
                "input_amount": "11",
                "placement_enqueue_attempted": True,
            },
        )
        bridge_store = Mock()
        bridge_store.get.return_value = None
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.object(server, "request_order_placement") as place:
            result = server.advance_arbitrage_placement()

        self.assertEqual(result["reason"], "placement_state_unknown")
        self.assertEqual(
            store.get_execution(execution["execution_id"])["state"], "paused"
        )
        place.assert_not_called()

    def test_placement_controller_reconciles_confirmed_order_id(self):
        store, execution = self.make_placement_ready_execution()
        request_id = "arb-place-confirmed-request-123"
        store.record_placement_intent(
            execution["execution_id"], 0, request_id, "11", "3.04"
        )
        store.set_leg_state(
            execution["execution_id"], 0, "placement_intent",
            facts={"balance_ready": True, "input_amount": "11"},
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {"outcome": "confirmed", "order_id": "5852669199"},
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_placement()

        self.assertEqual(result["execution_state"], "order_open")
        self.assertEqual(result["order_id"], "5852669199")
        current = store.get_execution(execution["execution_id"])
        self.assertEqual(current["legs"][0]["order_id"], "5852669199")
        self.assertEqual(current["legs"][0]["state"], "order_open")

    def test_balance_preparation_advances_only_after_confirmed_available_balance(self):
        store, execution = self.make_preparing_execution()
        request_id = "arb-balance-check-request-123"
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={"balance_request_id": request_id, "balance_attempt": 0},
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {
                "ok": True,
                "result": {
                    "available_base": "12",
                    "available_quote": "100",
                },
            },
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(result["reason"], "balance_sufficient")
        current = store.get_execution(execution["execution_id"])
        self.assertEqual(current["state"], "placing_order")
        self.assertTrue(current["legs"][0]["facts"]["balance_ready"])
        self.assertEqual(
            current["legs"][0]["facts"]["balance_currency"], "USDT"
        )

    def test_balance_preparation_accepts_persisted_bridge_payload_shape(self):
        store, execution = self.make_preparing_execution()
        request_id = "arb-balance-direct-result-123"
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={"balance_request_id": request_id, "balance_attempt": 0},
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {
                "pair": "USDT-BYN",
                "base_currency": "USDT",
                "quote_currency": "BYN",
                "available_base": "12",
                "available_quote": "100",
            },
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(result["reason"], "balance_sufficient")
        current = store.get_execution(execution["execution_id"])
        self.assertEqual(current["state"], "placing_order")
        self.assertTrue(current["legs"][0]["facts"]["balance_ready"])
        self.assertEqual(
            current["legs"][0]["facts"]["available_balance"], "12"
        )

    def test_balance_preparation_waits_for_initialized_open_order_snapshot(self):
        store, execution = self.make_preparing_execution()
        request_id = "arb-balance-check-no-snapshot-123"
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={"balance_request_id": request_id, "balance_attempt": 0},
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {
                "ok": True,
                "result": {
                    "available_base": "1",
                    "available_quote": "100",
                },
            },
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "initialized": False, "open": {},
             }, clear=False):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(
            result["reason"], "waiting_for_open_orders_snapshot"
        )
        self.assertEqual(
            store.get_execution(execution["execution_id"])["state"],
            "preparing_balance",
        )

    def test_balance_preparation_cancels_worst_order_when_balance_is_locked(self):
        store, execution = self.make_preparing_execution()
        request_id = "arb-balance-check-locked-123"
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={"balance_request_id": request_id, "balance_attempt": 0},
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {
                "ok": True,
                "result": {
                    "available_base": "1",
                    "available_quote": "100",
                },
            },
        }
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "initialized": True,
                 "open": {
                     "Bynex:1001": {
                         "id": "1001", "pair": "USDT-BYN",
                         "side": "Продажа", "order_type": "sellLimitOrder", "price": "3.07", "rest": "20",
                     },
                     "Bynex:1002": {
                         "id": "1002", "pair": "USDT-BYN",
                         "side": "Продажа", "order_type": "sellLimitOrder", "price": "3.06", "rest": "20",
                     },
                 },
             }, clear=False):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(result["reason"], "balance_order_cancel_queued")
        self.assertEqual(result["order_id"], "1001")
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "1001", "arbitrage"
        )
        facts = store.get_execution(execution["execution_id"])["legs"][0]["facts"]
        self.assertEqual(facts["balance_cancel_order_id"], "1001")
        self.assertEqual(facts["balance_cancel_order"], {
            "order_id": "1001",
            "pair": "USDT-BYN",
            "side": "SELL",
            "remaining_amount": "20",
        })

    def test_live_test_mode_uses_automatic_balance_release_for_locked_start_currency(self):
        store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "live-test-balance-release.db")
        )
        route = self.make_persistable_route()
        execution = store.create_execution(
            "USDT", "11", route, route, {"execution_mode": "live_test"}
        )
        request_id = "live-test-balance-check-123"
        store.add_leg(
            execution["execution_id"], 0, "USDT-BYN", "SELL",
            "USDT", "BYN", "11", "3.04",
            facts={
                "input_amount": "11",
                "balance_request_id": request_id,
                "balance_attempt": 0,
            },
        )
        store.set_execution_state(
            execution["execution_id"], "preparing_balance", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {
            "status": "succeeded",
            "result": {
                "pair": "USDT-BYN",
                "available_base": "1",
                "available_quote": "100",
            },
        }
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "initialized": True,
                 "open": {
                     "Bynex:1001": {
                         "id": "1001", "pair": "USDT-BYN",
                         "side": "Продажа", "order_type": "sellLimitOrder",
                         "price": "3.07", "rest": "20",
                     },
                 },
             }, clear=False):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(result["reason"], "balance_order_cancel_queued")
        self.assertEqual(result["order_id"], "1001")
        self.assertEqual(
            store.get_execution(execution["execution_id"])["state"],
            "preparing_balance",
        )
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "1001", "arbitrage"
        )

    def test_balance_preparation_persists_cancelled_order_after_bridge_confirmation(self):
        store, execution = self.make_preparing_execution()
        store.set_leg_state(
            execution["execution_id"], 0, "pending",
            facts={
                "balance_cancel_order_id": "1001",
                "balance_cancel_order": {
                    "order_id": "1001", "pair": "USDT-BYN",
                    "side": "SELL", "remaining_amount": "20",
                },
            },
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {"state": "confirmed"}
        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.advance_arbitrage_balance_preparation()

        self.assertEqual(result["reason"], "balance_cancel_confirmed")
        facts = store.get_execution(execution["execution_id"])["legs"][0]["facts"]
        self.assertEqual(len(facts["balance_cancelled_orders"]), 1)
        self.assertEqual(facts["balance_cancelled_orders"][0]["order_id"], "1001")
        self.assertEqual(facts["balance_cancelled_orders"][0]["pair"], "USDT-BYN")
        self.assertEqual(facts["balance_cancelled_orders"][0]["remaining_amount"], "20")
        self.assertEqual(facts["balance_cancel_order_id"], "")

    def test_arbitrage_balance_request_uses_durable_request_id(self):
        bridge_store = Mock()
        bridge_store.enqueue_order_balance.return_value = {
            "command_id": "arb-balance-request-123",
            "status": "queued",
        }
        with patch.object(server, "bridge_command_store", bridge_store):
            result = server.request_order_balance(
                "USDT-BYN", source="arbitrage",
                request_id="arb-balance-request-123",
            )

        self.assertEqual(result["status"], "queued")
        bridge_store.enqueue_order_balance.assert_called_once_with(
            "USDT-BYN", source="arbitrage",
            request_id="arb-balance-request-123",
        )

    def test_created_execution_recovers_missing_plan_legs_after_restart(self):
        store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "interrupted-plan.db")
        )
        execution = store.create_execution(
            "USDT", "100", {"steps": []}, {"profit": "1"},
            {"auto_execution_enabled": True},
        )
        planned_legs = [
            {
                "leg_index": index,
                "pair": pair,
                "side": "SELL",
                "input_currency": source,
                "output_currency": target,
                "requested_amount": amount,
                "requested_price": price,
                "input_amount": amount,
                "amount_currency": source,
                "expected_output": "10",
                "expected_gross_output": "10",
                "forecast_step": {"pair": pair},
            }
            for index, pair, source, target, amount, price in [
                (0, "USDT-BYN", "USDT", "BYN", "100", "3.00"),
                (1, "LTC-BYN", "LTC", "BYN", "1", "300"),
                (2, "LTC-USDT", "LTC", "USDT", "1", "100"),
            ]
        ]
        first = planned_legs[0]
        store.add_leg(
            execution["execution_id"], 0, first["pair"], first["side"],
            first["input_currency"], first["output_currency"],
            first["requested_amount"], first["requested_price"],
        )

        with patch.object(server, "arbitrage_execution_store", store), \
             patch.object(server, "build_arbitrage_execution_plan", return_value={
                 "start_currency": "USDT",
                 "start_amount": "100",
                 "legs": planned_legs,
             }):
            result = server.advance_arbitrage_plan_persistence()

        recovered = store.get_execution(execution["execution_id"])
        self.assertEqual(result["reason"], "execution_plan_recovered")
        self.assertEqual(recovered["state"], "preparing_balance")
        self.assertEqual(
            [leg["leg_index"] for leg in recovered["legs"]], [0, 1, 2]
        )
        self.assertTrue(all(leg["state"] == "pending" for leg in recovered["legs"]))
        self.assertTrue(all(leg["request_id"] is None for leg in recovered["legs"]))

    def test_order_cancellation_selection_uses_liquidity_priority_then_worst_price(self):
        orders = [
            {"id": "1004", "pair": "USDT-BYN", "side": "SELL", "price": "3.06", "rest": "10"},
            {"id": "1003", "pair": "USDT-BYN", "side": "SELL", "price": "3.07", "rest": "10"},
            {"id": "1002", "pair": "USDT-USD", "side": "Продажа", "order_type": "sellLimitOrder", "price": "1.01", "rest": "30"},
            {"id": "1001", "pair": "SOL-USDT", "side": "Покупка", "order_type": "buyLimitOrder", "price": "100", "rest": "1"},
            {"id": "1005", "pair": "LTC-USDT", "side": "Покупка", "order_type": "buyLimitOrder", "price": "1", "rest": "5"},
        ]

        selected = server.select_arbitrage_orders_to_cancel(
            orders, "USDT", "0", "140"
        )

        self.assertTrue(selected["sufficient"])
        self.assertEqual(
            [item["order_id"] for item in selected["orders"]],
            ["1001", "1005", "1002", "1003"],
        )
        self.assertEqual(Decimal(selected["estimated_release"]), Decimal("145.2625"))

    def test_order_cancellation_selection_reports_insufficient_locked_balance(self):
        selected = server.select_arbitrage_orders_to_cancel(
            [{"id": "other", "pair": "LTC-BYN", "side": "SELL", "price": "300", "rest": "5"}],
            "USDT", "2", "20",
        )

        self.assertFalse(selected["sufficient"])
        self.assertEqual(selected["orders"], [])
        self.assertEqual(selected["remaining_shortfall"], "18")

    def test_execution_plan_uses_worst_consumed_level_for_limit_prices(self):
        route = {
            "currency": "USDT",
            "amount": 11,
            "profit": 1,
            "margin": 10,
            "steps": [
                {
                    "edge": {"from": "USDT", "to": "BYN", "pair": "USDT-BYN", "side": "sell"},
                    "in": 11, "out": 33.49, "gross_output": 33.49,
                    "levels_used": [
                        {"price": 3.05, "input_amount": 5, "gross_output": 15.25},
                        {"price": 3.04, "input_amount": 6, "gross_output": 18.24},
                    ],
                },
                {
                    "edge": {"from": "BYN", "to": "LTC", "pair": "LTC-BYN", "side": "buy"},
                    "in": 33.49, "out": 0.1075, "gross_output": 0.1076,
                    "levels_used": [
                        {"price": 310, "input_amount": 16, "gross_output": 0.0516},
                        {"price": 311, "input_amount": 17.49, "gross_output": 0.0562},
                    ],
                },
                {
                    "edge": {"from": "LTC", "to": "USDT", "pair": "LTC-USDT", "side": "sell"},
                    "in": 0.1076, "out": 10.6, "gross_output": 10.7,
                    "levels_used": [
                        {"price": 100, "input_amount": 0.0538, "gross_output": 5.38},
                        {"price": 99, "input_amount": 0.0538, "gross_output": 5.3262},
                    ],
                },
            ],
        }

        plan = server.build_arbitrage_execution_plan(route)

        self.assertEqual(plan["start_currency"], "USDT")
        self.assertEqual(plan["legs"][0]["requested_price"], "3.04")
        self.assertEqual(plan["legs"][1]["requested_price"], "311")
        self.assertEqual(plan["legs"][2]["requested_price"], "99")
        self.assertEqual(plan["legs"][0]["requested_amount"], "11")
        self.assertEqual(plan["legs"][1]["input_amount"], "33.49")
        self.assertGreater(Decimal(plan["legs"][1]["requested_amount"]), 0)

    def test_execution_plan_rejects_steps_without_consumed_book_levels(self):
        with self.assertRaisesRegex(ValueError, "уровни стакана"):
            server.build_arbitrage_execution_plan({
                "currency": "USDT", "amount": 10,
                "steps": [{
                    "edge": {"from": "USDT", "to": "BYN", "pair": "USDT-BYN", "side": "sell"},
                    "in": 10, "out": 30, "gross_output": 30,
                    "levels_used": [],
                }],
            })

    def test_remaining_route_is_repriced_from_actual_intermediate_balance(self):
        remaining_steps = [
            {"edge": {
                "from": "BYN", "to": "LTC", "pair": "LTC-BYN",
                "side": "buy",
            }},
            {"edge": {
                "from": "LTC", "to": "USDT", "pair": "LTC-USDT",
                "side": "sell",
            }},
        ]
        books = [
            {"pair": "LTC-BYN", "book": {
                "bids": [{"price": 300, "volume": 10}],
                "asks": [{"price": 310, "volume": 10}],
            }},
            {"pair": "LTC-USDT", "book": {
                "bids": [{"price": 400, "volume": 10}],
                "asks": [{"price": 410, "volume": 10}],
            }},
        ]

        route = server.recalculate_arbitrage_remaining_route(
            remaining_steps, books, "BYN", 3, 0.001,
            end_currency="USDT", reference_amount=3.5,
        )

        self.assertIsNotNone(route)
        self.assertEqual(route["start_currency"], "BYN")
        self.assertEqual(route["end_currency"], "USDT")
        self.assertEqual(len(route["steps"]), 2)
        self.assertGreater(route["final_amount"], 3.5)
        self.assertGreater(route["profit"], 0)

    def test_remaining_route_is_rejected_when_fresh_book_has_insufficient_depth(self):
        remaining_steps = [{
            "edge": {
                "from": "BYN", "to": "LTC", "pair": "LTC-BYN",
                "side": "buy",
            }
        }]
        books = [{
            "pair": "LTC-BYN",
            "book": {
                "bids": [{"price": 300, "volume": 10}],
                "asks": [{"price": 310, "volume": 0.001}],
            },
        }]

        route = server.recalculate_arbitrage_remaining_route(
            remaining_steps, books, "BYN", 3, 0.001,
            end_currency="LTC",
        )

        self.assertIsNone(route)

    def test_final_notification_uses_original_forecast_prices_and_actual_result(self):
        payload = {
            "execution_id": "execution-notification-123",
            "result_status": "Успех",
            "start_currency": "USDT",
            "start_amount": "100",
            "stop_reason": None,
            "legs": [{
                "pair": "USDT-BYN",
                "side": "SELL",
                "requested_price": "3.04",
                "facts": {
                    "forecast_limit_price": "3.04",
                    "balance_cancelled_orders": [{
                        "order_id": "1001", "pair": "USDT-BYN",
                        "side": "SELL", "remaining_amount": "20",
                    }],
                },
            }],
            "actual_result": {
                "spent_start_amount": "100",
                "final_start_currency_amount": "101.2",
                "unspent_start_currency_amount": "0",
                "ending_start_currency_balance": "101.2",
                "profit_scope": "completed_portion_only",
                "profit": "1.2",
                "profit_currency": "USDT",
                "fees": {"BYN": "0.1"},
            },
        }

        message = server.format_arbitrage_execution_notification(payload)

        self.assertIn("USDT-BYN: 3.04", message)
        self.assertIn("Отменённые ордера для освобождения баланса:", message)
        self.assertIn("№1001 — USDT-BYN — 20.00 USDT", message)
        self.assertIn("Результат: 1.20 USDT", message)
        self.assertIn("Итоговый баланс стартовой валюты: 101.20 USDT", message)
        self.assertIn("Объём расчёта P/L: только завершённая часть", message)
        self.assertIn("0.10 BYN", message)

    def test_failed_final_notification_does_not_report_profit(self):
        payload = {
            "execution_id": "execution-notification-456",
            "result_status": "Неуспех",
            "start_currency": "USDT",
            "start_amount": "100",
            "stop_reason": "market_not_profitable",
            "legs": [],
            "actual_result": {"profit": None},
        }

        message = server.format_arbitrage_execution_notification(payload)

        self.assertIn("market_not_profitable", message)
        self.assertIn("не рассчитывались", message)
        self.assertNotIn("Результат:", message)

    def test_user_cancel_stops_chain_and_requests_active_order_cancel(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669230", command_state="completed",
        )
        self.store.set_execution_state(
            self.execution_id, "order_open", current_leg=0
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.request_arbitrage_chain_cancel(self.execution_id)

        self.assertEqual(result["reason"], "active_order_cancel_queued")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["stop_reason"], "user_cancel_requested")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "5852669230", "arbitrage"
        )

    def test_user_cancel_waits_for_inflight_placement_result(self):
        self.store.record_placement_intent(
            self.execution_id, 0, self.request_id, "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id, command_state="queued"
        )
        bridge_store = Mock()
        bridge_store.get.return_value = {"status": "running"}
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            result = server.request_arbitrage_chain_cancel(self.execution_id)

        self.assertEqual(result["reason"], "waiting_for_inflight_placement")
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancel_requested")
        self.assertEqual(execution["stop_reason"], "user_cancel_requested")
        self.assertIsNone(execution["legs"][0]["order_id"])

    def test_confirmed_inflight_placement_is_cancelled_when_user_requested_stop(self):
        self.store.record_placement_intent(
            self.execution_id, 0, self.request_id, "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id, command_state="queued"
        )
        self.store.set_execution_state(
            self.execution_id, "cancel_requested",
            reason="user_cancel_requested", current_leg=0,
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = None
        bridge_store.enqueue_order_cancel.return_value = {
            "created": True, "operation": {"state": "queued"},
        }
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "succeeded",
                result={"outcome": "confirmed", "order_id": "5852669231"},
            )

        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["stop_reason"], "user_cancel_requested")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")
        bridge_store.enqueue_order_cancel.assert_called_once_with(
            "Bynex", "5852669231", "arbitrage"
        )

    def test_user_cancel_finalizes_only_after_order_close_confirmation(self):
        self.store.attach_placement_result(
            self.execution_id, 0, self.request_id,
            order_id="5852669232", command_state="completed",
        )
        self.store.set_leg_state(self.execution_id, 0, "cancel_requested")
        self.store.set_execution_state(
            self.execution_id, "cancelling_remainder",
            reason="user_cancel_requested", current_leg=0,
        )
        bridge_store = Mock()
        bridge_store.get_order_close_operation.return_value = {
            "state": "awaiting_verification", "source": "arbitrage",
        }
        bridge_store.update_order_close_state.return_value = True
        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.object(server, "bridge_command_store", bridge_store), \
             patch.dict(server.orders_state, {
                 "pending": {}, "open": {}, "closed": [],
             }, clear=False):
            result = server.process_order_transactions(
                "5852669232", [{
                    "id": "tx-user-cancel", "amount": "20",
                    "price": "3.00", "fee": "0", "feeCurrency": None,
                }], open_order_absent=True
            )

        self.assertTrue(result["close_confirmed"])
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "cancelling_remainder")
        self.assertEqual(execution["stop_reason"], "user_cancel_requested")
        self.assertEqual(execution["legs"][0]["state"], "cancel_requested")

        with patch.object(server, "arbitrage_execution_store", self.store), \
             patch.dict(server.orders_state, {
                 "open": {}, "pending": {}, "closed": [],
                 "history_records": {}, "updated_at": None,
             }, clear=False), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            server.process_order_history("Bynex", "canceled", {
                "order": {
                    "id": "5852669232", "amount": "100", "rest": "100",
                    "executionPercent": "0", "currencyPair": "USDT-BYN",
                    "orderType": "sellLimitOrder", "price": "3.00",
                },
                "sum": "0", "closeDate": "2026-12-28T18:00:00Z",
            })

        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "failed")
        self.assertEqual(execution["stop_reason"], "user_cancelled")
        self.assertIsNone(execution["actual_result"]["profit"])

    def test_service_worker_pre_dispatch_placement_rejection_is_definitive(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "failed",
                error="invalid_orders_place_source [stage: validate_command]",
            )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(
            execution["legs"][0]["facts"]["placement_outcome"],
            "rejected",
        )
        self.assertEqual(
            execution["legs"][0]["facts"]["placement_error"],
            "invalid_orders_place_source [stage: validate_command]",
        )
        self.assertEqual(
            execution["legs"][0]["facts"]["placement_diagnostics"]["worker_stage"],
            "validate_command",
        )

    def test_rejected_bridge_result_pauses_execution_with_diagnostic_stage(self):
        with patch.object(server, "arbitrage_execution_store", self.store):
            server.reconcile_arbitrage_placement_result(
                self.request_id, "failed",
                result={
                    "outcome": "rejected",
                    "reason": "insufficient_quote_balance",
                    "diagnostics": {
                        "diagnostic_stage": "Проверка суммы и доступного остатка",
                        "worker_stage": "process_wallet_response",
                    },
                },
                error="insufficient_quote_balance",
            )
        execution = self.store.get_execution(self.execution_id)
        self.assertEqual(execution["state"], "paused")
        self.assertEqual(execution["stop_reason"], "insufficient_quote_balance")
        facts = execution["legs"][0]["facts"]
        self.assertEqual(
            facts["placement_diagnostics"]["diagnostic_stage"],
            "Проверка суммы и доступного остатка",
        )
        self.assertEqual(
            facts["placement_diagnostics"]["worker_stage"],
            "process_wallet_response",
        )


if __name__ == "__main__":
    unittest.main()


class ArbitrageLiveTestModeTests(unittest.TestCase):
    def test_starting_currencies_are_limited_to_usd_usdt_and_byn(self):
        candidate = json.loads(json.dumps(server.DEFAULT_CONFIG))
        candidate["arbitrage"] = {
            "starting_assets": [
                {"currency": "BTC", "amount": 0.001},
                {"currency": "USD", "amount": 2},
            ],
            "min_profit_by_currency": {
                "USD": 1, "USDT": 2, "BYN": 3,
                "BTC": 4, "LTC": 5, "ETH": 6, "SOL": 7,
            },
        }

        normalized = server.validate_config(candidate)["arbitrage"]

        self.assertEqual(normalized["starting_assets"], [{"currency": "USD", "amount": 2.0}])
        self.assertEqual(
            normalized["min_profit_by_currency"],
            {"USD": 1.0, "USDT": 2.0, "BYN": 3.0},
        )

    def test_exact_live_test_route_is_recognized(self):
        route = {"currency": "USDT", "amount": 2.0, "steps": [
            {"edge": {"pair": "USDT-USD", "side": "sell", "from": "USDT", "to": "USD"}},
            {"edge": {"pair": "SOL-USD", "side": "buy", "from": "USD", "to": "SOL"}},
            {"edge": {"pair": "SOL-USDT", "side": "sell", "from": "SOL", "to": "USDT"}},
        ]}
        self.assertTrue(server.live_test_route_is_exact(route))
        route["amount"] = 2.01
        self.assertFalse(server.live_test_route_is_exact(route))

    def test_two_usdt_sol_live_test_plan_passes_exchange_minimums(self):
        route = {
            "currency": "USDT", "amount": 2.0, "end_currency": "USDT",
            "steps": [
                {"edge": {"pair": "USDT-USD", "side": "sell", "from": "USDT", "to": "USD"},
                 "levels_used": [{"price": 0.99}], "in": 2.0, "out": 1.98},
                {"edge": {"pair": "SOL-USD", "side": "buy", "from": "USD", "to": "SOL"},
                 "levels_used": [{"price": 60.25}], "in": 1.98, "out": 0.0327},
                {"edge": {"pair": "SOL-USDT", "side": "sell", "from": "SOL", "to": "USDT"},
                 "levels_used": [{"price": 60.0}], "in": 0.0327, "out": 1.962},
            ],
        }

        plan = server.build_arbitrage_execution_plan(route)

        self.assertEqual(len(plan["legs"]), 3)
        self.assertEqual([leg["pair"] for leg in plan["legs"]], ["USDT-USD", "SOL-USD", "SOL-USDT"])
        self.assertGreaterEqual(float(plan["legs"][1]["requested_amount"]), 0.01)
        self.assertGreaterEqual(float(plan["legs"][2]["requested_amount"]), 0.01)

    def test_two_usdt_sol_live_test_is_rejected_when_sol_price_exceeds_budget(self):
        route = {
            "currency": "USDT", "amount": 2.0, "end_currency": "USDT",
            "steps": [
                {"edge": {"pair": "USDT-USD", "side": "sell", "from": "USDT", "to": "USD"},
                 "levels_used": [{"price": 0.99}], "in": 2.0, "out": 1.98},
                {"edge": {"pair": "SOL-USD", "side": "buy", "from": "USD", "to": "SOL"},
                 "levels_used": [{"price": 250}], "in": 1.98, "out": 0.0079},
                {"edge": {"pair": "SOL-USDT", "side": "sell", "from": "SOL", "to": "USDT"},
                 "levels_used": [{"price": 249}], "in": 0.0079, "out": 1.96},
            ],
        }

        with self.assertRaisesRegex(ValueError, "Минимальный размер ордера для SOL-USD: 0.01 SOL"):
            server.build_arbitrage_execution_plan(route)

    def test_live_test_route_calculation_keeps_negative_margin(self):
        books = [
            {"pair": "USDT-USD", "book": {"bids": [{"price": 0.99, "volume": 100}], "asks": [{"price": 1.00, "volume": 100}]}},
            {"pair": "SOL-USD", "book": {"bids": [{"price": 60.2, "volume": 10}], "asks": [{"price": 60.25, "volume": 10}]}},
            {"pair": "SOL-USDT", "book": {"bids": [{"price": 60.0, "volume": 10}], "asks": [{"price": 60.1, "volume": 10}]}},
        ]
        route = server.build_live_test_route(books, 0.0)
        self.assertIsNotNone(route)
        self.assertTrue(server.live_test_route_is_exact(route))
        self.assertLess(route["profit"], 0)
        self.assertLess(route["margin"], 0)

        plan = server.build_arbitrage_execution_plan(route)
        self.assertEqual(
            [leg["pair"] for leg in plan["legs"]],
            ["USDT-USD", "SOL-USD", "SOL-USDT"],
        )
        self.assertGreaterEqual(float(plan["legs"][1]["requested_amount"]), 0.01)
        self.assertGreaterEqual(float(plan["legs"][2]["requested_amount"]), 0.01)

    def test_live_test_mode_is_identified_from_execution_snapshot(self):
        self.assertTrue(server.is_live_test_execution({"config_snapshot": {"execution_mode": "live_test"}}))
        self.assertFalse(server.is_live_test_execution({"config_snapshot": {"arbitrage": {"auto_execution_enabled": True}}}))
