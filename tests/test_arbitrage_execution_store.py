import os
import sqlite3
import tempfile
from contextlib import closing
import unittest

from arbitrage_execution import ArbitrageExecutionStore


class ArbitrageExecutionStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "execution.db")
        )
        self.execution = self.store.create_execution(
            "USDT", "100",
            {"steps": [{"pair": "USDT-BYN", "price": "3.00"}]},
            {"profit": "1.25", "margin": "1.25"},
            {"auto_enabled": True},
        )
        self.execution_id = self.execution["execution_id"]
        self.store.add_leg(
            self.execution_id, 0, "USDT-BYN", "SELL",
            "USDT", "BYN", "100", "3.00",
        )

    def tearDown(self):
        self.temp.cleanup()

    def test_only_one_active_execution_is_allowed_globally(self):
        with self.assertRaises(ValueError):
            self.store.create_execution(
                "BYN", "50", {"steps": []}, {"profit": "1"}, {"auto_enabled": True}
            )

    def test_execution_history_is_sorted_by_chain_creation_not_completion(self):
        ordered = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "history-order.db")
        )
        older = ordered.create_execution(
            "USDT", "10", {"steps": []}, {"profit": "0"}, {}
        )
        ordered.finalize_execution(
            older["execution_id"], False, {"profit": None}, "stopped"
        )
        newer = ordered.create_execution(
            "BYN", "20", {"steps": []}, {"profit": "0"}, {}
        )
        ordered.finalize_execution(
            newer["execution_id"], False, {"profit": None}, "stopped"
        )
        with sqlite3.connect(ordered.database_path) as connection:
            connection.execute(
                "UPDATE arbitrage_executions SET created_at = ?, updated_at = ? WHERE execution_id = ?",
                ("2026-12-27T10:00:00+00:00", "2026-12-27T10:01:00+00:00", older["execution_id"]),
            )
            connection.execute(
                "UPDATE arbitrage_executions SET created_at = ?, updated_at = ? WHERE execution_id = ?",
                ("2026-12-27T09:00:00+00:00", "2026-12-27T11:00:00+00:00", newer["execution_id"]),
            )
        history = ordered.list_history()
        self.assertEqual(history[0]["execution_id"], older["execution_id"])

    def test_force_cancel_keeps_history_and_releases_active_slot(self):
        finalized = self.store.force_cancel_execution(self.execution_id)
        self.assertEqual(finalized["state"], "cancelled")
        self.assertEqual(finalized["result_status"], "Отменена принудительно")
        self.assertEqual(finalized["stop_reason"], "force_cancelled_by_user")
        self.assertTrue(finalized["actual_result"]["force_cancelled"])
        self.assertIsNone(self.store.get_active_execution())
        history = self.store.list_history()
        self.assertEqual(history[0]["execution_id"], self.execution_id)
        self.assertEqual(history[0]["state"], "cancelled")
        self.assertIsNone(history[0]["actual_result"]["profit"])

    def test_force_cancel_rejects_any_leg_with_placement_intent(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-force-cancel-1234", "100", "3.00"
        )
        with self.assertRaisesRegex(ValueError, "намерение размещения"):
            self.store.force_cancel_execution(self.execution_id)
        self.assertIsNotNone(self.store.get_active_execution())

    def test_transaction_facts_are_available_in_execution_detail(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-1", "5852669117"
        )
        self.store.record_transactions(self.execution_id, 0, [
            {"id": "tx-1", "amount": "10", "price": "3.01"}
        ])
        detail = self.store.get_execution(self.execution_id)
        self.assertEqual(detail["legs"][0]["transactions"][0]["transaction_id"], "tx-1")

    def test_fill_progress_uses_last_new_transaction_not_last_poll(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-progress-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-progress", "5852669120"
        )
        tx = {"id": "tx-progress", "amount": "25", "price": "3.00"}
        self.store.record_transactions(self.execution_id, 0, [tx])
        first = self.store.get_leg_fill_progress(self.execution_id, 0)
        self.store.record_transactions(self.execution_id, 0, [tx])
        second = self.store.get_leg_fill_progress(self.execution_id, 0)

        self.assertEqual(first["filled_amount"], "25")
        self.assertEqual(first["remaining_amount"], "75")
        self.assertTrue(first["has_fills"])
        self.assertFalse(first["fully_filled"])
        self.assertIsNotNone(first["last_transaction_at"])
        self.assertEqual(
            second["last_transaction_at"], first["last_transaction_at"]
        )
        self.assertEqual(
            second["activity_reference_at"], first["activity_reference_at"]
        )

    def test_fill_progress_falls_back_to_order_placement_time_without_fills(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-no-fill-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-no-fill", "5852669121"
        )
        progress = self.store.get_leg_fill_progress(self.execution_id, 0)

        self.assertEqual(progress["filled_amount"], "0")
        self.assertFalse(progress["has_fills"])
        self.assertIsNone(progress["last_transaction_at"])
        self.assertEqual(progress["activity_reference_at"], self.store.get_leg(
            self.execution_id, 0
        )["placed_at"])

    def test_actual_sell_output_subtracts_fee_in_received_currency(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-actual-sell-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-actual-sell", "5852669130"
        )
        self.store.record_transactions(self.execution_id, 0, [{
            "id": "tx-actual-sell", "amount": "2", "price": "3.00",
            "fee": "0.1", "feeCurrency": "BYN",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 0)
        self.assertEqual(actual["input_spent"], "2")
        self.assertEqual(actual["gross_output"], "6.00")
        self.assertEqual(actual["net_output"], "5.90")
        self.assertEqual(actual["fees"], {"BYN": "0.1"})
        self.assertEqual(actual["output_currency"], "BYN")

    def test_actual_buy_output_subtracts_fee_only_when_fee_is_in_output_currency(self):
        self.store.add_leg(
            self.execution_id, 1, "USDT-BYN", "BUY", "BYN", "USDT", "300", "3.00"
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-actual-buy-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-actual-buy", "5852669131"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "tx-actual-buy", "amount": "10", "price": "3.00",
            "fee": "0.02", "feeCurrency": "USDT",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 1)
        self.assertEqual(actual["input_spent"], "30.00")
        self.assertEqual(actual["gross_output"], "10")
        self.assertEqual(actual["net_output"], "9.98")
        self.assertEqual(actual["fees"], {"USDT": "0.02"})

    def test_actual_flow_adds_fee_charged_in_input_currency(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-input-fee-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-input-fee", "5852669133"
        )
        self.store.record_transactions(self.execution_id, 0, [{
            "id": "tx-input-fee", "amount": "2", "price": "3.00",
            "fee": "0.1", "feeCurrency": "USDT",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 0)
        self.assertEqual(actual["input_spent"], "2.1")
        self.assertEqual(actual["net_output"], "6.00")

    def test_actual_flow_rejects_fee_in_unrelated_currency(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-third-fee-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-third-fee", "5852669134"
        )
        self.store.record_transactions(self.execution_id, 0, [{
            "id": "tx-third-fee", "amount": "2", "price": "3.00",
            "fee": "0.1", "feeCurrency": "BTC",
        }])
        with self.assertRaisesRegex(ValueError, "третьей валюте"):
            self.store.get_leg_actual_output(self.execution_id, 0)

    def test_missing_fee_currency_is_inferred_from_pair_and_matching_totals(self):
        self.store.add_leg(
            self.execution_id, 1, "SOL-USDT", "SELL", "SOL", "USDT",
            "0.03259771", "60.32",
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-sol-fee-inference-123",
            "0.03259771", "60.32",
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-sol-fee-inference", "5885079473"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "tx-sol-fee-inference",
            "amount": "0.03259771",
            "price": "60.32",
            "fee": "0.004915734668",
            "feeCurrency": None,
            "totalWithoutFee": "1.9662938672",
            "totalWithFee": "1.961378132532",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 1)
        self.assertEqual(actual["input_currency"], "SOL")
        self.assertEqual(actual["output_currency"], "USDT")
        self.assertEqual(actual["input_spent"], "0.03259771")
        self.assertEqual(actual["gross_output"], "1.9662938672")
        self.assertEqual(actual["net_output"], "1.961378132532")
        self.assertEqual(actual["fees"], {"USDT": "0.004915734668"})
        self.assertEqual(actual["fee_currency_inferences"], [{
            "transaction_id": "tx-sol-fee-inference",
            "currency": "USDT",
            "basis": "pair_quote_and_matching_transaction_totals",
        }])

    def test_missing_fee_currency_for_buy_is_inferred_as_quote_input_currency(self):
        self.store.add_leg(
            self.execution_id, 1, "USDT-BYN", "BUY", "BYN", "USDT",
            "30", "3.00",
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-buy-fee-inference-123",
            "30", "3.00",
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-buy-fee-inference", "5885079475"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "tx-buy-fee-inference",
            "amount": "10",
            "price": "3.00",
            "fee": "0.02",
            "feeCurrency": None,
            "totalWithoutFee": "30.00",
            "totalWithFee": "30.02",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 1)
        self.assertEqual(actual["input_spent"], "30.02")
        self.assertEqual(actual["gross_output"], "10")
        self.assertEqual(actual["net_output"], "10")
        self.assertEqual(actual["fees"], {"BYN": "0.02"})

    def test_missing_fee_currency_for_buy_sol_usd_uses_quote_total_increase(self):
        self.store.add_leg(
            self.execution_id, 1, "SOL-USD", "BUY", "USD", "SOL",
            "2.01", "60.27",
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-sol-usd-buy-fee-123",
            "2.01", "60.27",
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-sol-usd-buy-fee", "5890245993"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "3077391548",
            "amount": "0.03333296",
            "price": "60.27",
            "fee": "0.005022443748",
            "feeCurrency": None,
            "totalWithoutFee": "2.0089774992",
            "totalWithFee": "2.013999942948",
        }])

        actual = self.store.get_leg_actual_output(self.execution_id, 1)
        self.assertEqual(actual["input_spent"], "2.013999942948")
        self.assertEqual(actual["gross_output"], "0.03333296")
        self.assertEqual(actual["net_output"], "0.03333296")
        self.assertEqual(actual["fees"], {"USD": "0.005022443748"})
        self.assertEqual(actual["fee_currency_inferences"][0]["currency"], "USD")

    def test_missing_fee_currency_for_buy_rejects_sell_direction_totals(self):
        self.store.add_leg(
            self.execution_id, 1, "SOL-USD", "BUY", "USD", "SOL",
            "2.01", "60.27",
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-buy-wrong-delta-123",
            "2.01", "60.27",
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-buy-wrong-delta", "5890245994"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "tx-buy-wrong-delta",
            "amount": "0.03333296",
            "price": "60.27",
            "fee": "0.005022443748",
            "feeCurrency": None,
            "totalWithoutFee": "2.0089774992",
            "totalWithFee": "2.003955055452",
        }])
        with self.assertRaisesRegex(ValueError, "не подтверждают валюту"):
            self.store.get_leg_actual_output(self.execution_id, 1)

    def test_missing_fee_currency_is_not_inferred_from_inconsistent_totals(self):
        self.store.add_leg(
            self.execution_id, 1, "SOL-USDT", "SELL", "SOL", "USDT",
            "0.03259771", "60.32",
        )
        self.store.record_placement_intent(
            self.execution_id, 1, "request-id-sol-bad-totals-123",
            "0.03259771", "60.32",
        )
        self.store.attach_placement_result(
            self.execution_id, 1, "command-sol-bad-totals", "5885079474"
        )
        self.store.record_transactions(self.execution_id, 1, [{
            "id": "tx-sol-bad-totals",
            "amount": "0.03259771",
            "price": "60.32",
            "fee": "0.004915734668",
            "feeCurrency": None,
            "totalWithoutFee": "1.9662938672",
            "totalWithFee": "1.9614",
        }])
        with self.assertRaisesRegex(ValueError, "не подтверждают валюту"):
            self.store.get_leg_actual_output(self.execution_id, 1)

    def test_actual_output_rejects_fee_without_currency(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-missing-fee-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-missing-fee", "5852669132"
        )
        self.store.record_transactions(self.execution_id, 0, [{
            "id": "tx-missing-fee-currency", "amount": "2", "price": "3.00",
            "fee": "0.1",
        }])
        with self.assertRaisesRegex(ValueError, "валют"):
            self.store.get_leg_actual_output(self.execution_id, 0)

    def test_pending_leg_plan_can_be_repriced_before_placement_intent(self):
        self.store.add_leg(
            self.execution_id, 1, "LTC-BYN", "BUY", "BYN", "LTC",
            "0.1", "310",
        )
        updated = self.store.update_pending_leg_plan(
            self.execution_id, 1, "0.12", "312",
            facts={"recalculated_at": "2026-12-25T00:00:00+00:00"},
        )
        self.assertEqual(updated["requested_amount"], "0.12")
        self.assertEqual(updated["requested_price"], "312")
        self.assertEqual(updated["facts"]["recalculated_at"], "2026-12-25T00:00:00+00:00")

    def test_pending_leg_plan_cannot_change_after_placement_intent(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-already-placed-123", "100", "3.00"
        )
        with self.assertRaisesRegex(ValueError, "после сохранения намерения"):
            self.store.update_pending_leg_plan(
                self.execution_id, 0, "90", "3.01"
            )

    def test_repeated_empty_transaction_polls_do_not_create_state_events(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-empty-poll-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-empty-poll",
            order_id="5852669250", command_state="completed",
        )
        with closing(sqlite3.connect(self.store.database_path)) as connection:
            before = connection.execute(
                "SELECT COUNT(*) FROM arbitrage_execution_events WHERE execution_id = ?",
                (self.execution_id,),
            ).fetchone()[0]

        self.store.record_transactions(self.execution_id, 0, [])
        self.store.record_transaction_poll(self.execution_id, 0)
        self.store.record_transactions(self.execution_id, 0, [])
        self.store.record_transaction_poll(self.execution_id, 0)

        with closing(sqlite3.connect(self.store.database_path)) as connection:
            after = connection.execute(
                "SELECT COUNT(*) FROM arbitrage_execution_events WHERE execution_id = ?",
                (self.execution_id,),
            ).fetchone()[0]
        self.assertEqual(after, before)
        self.assertIsNotNone(
            self.store.get_leg_fill_progress(
                self.execution_id, 0
            )["last_transactions_poll_at"]
        )

    def test_full_fill_is_distinguished_from_partial_fill(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-full-fill-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-full-fill", "5852669117"
        )
        self.store.record_transactions(self.execution_id, 0, [
            {"id": "tx-full", "amount": "100", "price": "3.00"}
        ])
        self.assertEqual(
            self.store.get_leg(self.execution_id, 0)["state"], "filled"
        )

    def test_partial_fill_stays_partial_when_transactions_are_repolled(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-partial-123", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-partial", "5852669118"
        )
        tx = {"id": "tx-partial", "amount": "25", "price": "3.00"}
        self.store.record_transactions(self.execution_id, 0, [tx])
        self.store.record_transactions(self.execution_id, 0, [tx])
        self.assertEqual(
            self.store.get_leg(self.execution_id, 0)["state"], "partially_filled"
        )

    def test_non_finite_transaction_values_are_rejected(self):
        with self.assertRaises(ValueError):
            self.store.record_transactions(self.execution_id, 0, [
                {"id": "tx-nan", "amount": "NaN", "price": "3.01"}
            ])

    def test_execution_and_leg_survive_store_restart(self):
        self.store.set_execution_state(
            self.execution_id, "placing_order", current_leg=0
        )
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        restarted = ArbitrageExecutionStore(
            os.path.join(self.temp.name, "execution.db")
        )
        active = restarted.get_active_execution()
        self.assertEqual(active["execution_id"], self.execution_id)
        self.assertEqual(active["current_leg"], 0)
        self.assertEqual(active["legs"][0]["state"], "placement_intent")
        self.assertEqual(active["legs"][0]["request_id"], "request-id-1234567890")

    def test_leg_can_be_found_by_exchange_order_id(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-1", "5852669117"
        )
        self.assertEqual(
            self.store.find_leg_by_order_id("5852669117"),
            {"execution_id": self.execution_id, "leg_index": 0},
        )
        self.assertIsNone(self.store.find_leg_by_order_id("missing"))

    def test_transaction_insert_is_idempotent(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-1", "5852669117"
        )
        tx = {
            "id": "tx-1", "amount": "10", "price": "3.01",
            "fee": "0.0301", "feeCurrency": "BYN",
            "totalWithoutFee": "30.1", "totalWithFee": "30.0699",
        }
        first = self.store.record_transactions(self.execution_id, 0, [tx])
        second = self.store.record_transactions(self.execution_id, 0, [tx])
        self.assertEqual(first["inserted"], 1)
        self.assertEqual(second["inserted"], 0)
        self.assertEqual(len(second["transactions"]), 1)
        self.assertEqual(second["transactions"][0]["fee_currency"], "BYN")

    def test_poll_diagnostics_persist_latest_and_only_emit_changed_events(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-1", "5852669117"
        )
        diagnostic = {
            "polled_at": "2026-12-27T10:00:00+00:00",
            "bridge_state": "order_open",
            "exchange_http_status": 200,
            "server_http_status": 200,
            "transaction_count": 0,
        }
        self.store.record_poll_diagnostics(
            self.execution_id, 0, "5852669117", diagnostic
        )
        first_events = [
            event for event in self.store.get_execution(self.execution_id)["events"]
            if event["event_type"] == "transaction_poll_diagnostic_changed"
        ]
        self.assertEqual(len(first_events), 1)
        self.store.record_poll_diagnostics(
            self.execution_id, 0, "5852669117", diagnostic
        )
        second_events = [
            event for event in self.store.get_execution(self.execution_id)["events"]
            if event["event_type"] == "transaction_poll_diagnostic_changed"
        ]
        self.assertEqual(len(second_events), 1)
        latest = self.store.get_leg(self.execution_id, 0)["facts"]["arbitrage_poll_diagnostics"]
        self.assertEqual(latest["exchange_http_status"], 200)
        self.assertEqual(latest["requested_amount"], "100")
        self.assertEqual(latest["filled_amount"], "0")
        self.assertEqual(latest["remaining_amount"], "100")
        with self.assertRaisesRegex(ValueError, "другому ордеру"):
            self.store.record_poll_diagnostics(
                self.execution_id, 0, "wrong-order", diagnostic
            )

    def test_history_keeps_status_and_actual_result_separate(self):
        result = {
            "spent_start_amount": "100",
            "final_start_currency_amount": "101.10",
            "profit": "1.10",
            "profit_currency": "USDT",
            "fees": [{"amount": "0.01", "currency": "BYN"}],
        }
        self.store.set_leg_state(self.execution_id, 0, "filled")
        finalized = self.store.finalize_execution(
            self.execution_id, True, result
        )
        self.assertEqual(finalized["result_status"], "Успех")
        self.assertEqual(finalized["actual_result"], result)
        history = self.store.list_history()
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["result_status"], "Успех")
        self.assertEqual(history[0]["actual_result"]["profit"], "1.10")

    def test_finalization_queues_one_durable_notification(self):
        self.store.set_leg_state(self.execution_id, 0, "filled")
        result = {
            "spent_start_amount": "100",
            "final_start_currency_amount": "101",
            "profit": "1",
            "profit_currency": "USDT",
        }
        self.store.finalize_execution(self.execution_id, True, result)

        pending = self.store.list_pending_execution_notifications()
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["execution_id"], self.execution_id)
        self.assertEqual(pending[0]["payload"]["result_status"], "Успех")
        self.assertEqual(pending[0]["payload"]["actual_result"]["profit"], "1")
        self.store.mark_execution_notification(
            self.execution_id, "arbitrage", "sent"
        )
        self.assertEqual(
            self.store.list_pending_execution_notifications(), []
        )

    def test_success_cannot_be_recorded_before_all_legs_are_filled(self):
        result = {
            "spent_start_amount": "100",
            "final_start_currency_amount": "101",
            "profit": "1",
            "profit_currency": "USDT",
        }
        with self.assertRaises(ValueError):
            self.store.finalize_execution(self.execution_id, True, result)

    def test_success_can_include_partially_filled_leg_with_cancelled_remainder(self):
        self.store.set_leg_state(
            self.execution_id, 0, "partially_filled_cancelled"
        )
        result = {
            "spent_start_amount": "50",
            "final_start_currency_amount": "51",
            "profit": "1",
            "profit_currency": "USDT",
        }
        finalized = self.store.finalize_execution(
            self.execution_id, True, result
        )
        self.assertEqual(finalized["state"], "succeeded")
        self.assertEqual(finalized["legs"][0]["state"], "partially_filled_cancelled")

    def test_failed_execution_cannot_contain_calculated_profit(self):
        with self.assertRaises(ValueError):
            self.store.finalize_execution(
                self.execution_id, False, {"profit": "0.5"}
            )

    def test_failed_execution_can_store_realized_facts_without_revaluation(self):
        result = {
            "completed_legs": 1,
            "transactions": [{"amount": "10", "price": "3.01"}],
            "remaining_assets": {"BYN": "30.0699"},
            "profit": None,
        }
        finalized = self.store.finalize_execution(
            self.execution_id, False, result, "market_not_profitable"
        )
        self.assertEqual(finalized["result_status"], "Неуспех")
        self.assertIsNone(finalized["actual_result"]["profit"])
        self.assertEqual(self.store.list_history()[0]["actual_result"], result)

    def test_unknown_placement_result_is_paused_not_retried(self):
        self.store.record_placement_intent(
            self.execution_id, 0, "request-id-1234567890", "100", "3.00"
        )
        self.store.attach_placement_result(
            self.execution_id, 0, "command-1",
            command_state="uncertain",
        )
        leg = self.store.get_leg(self.execution_id, 0)
        self.assertEqual(leg["state"], "paused")
        self.assertEqual(leg["request_id"], "request-id-1234567890")
        with self.assertRaises(ValueError):
            self.store.record_placement_intent(
                self.execution_id, 0, "request-id-0987654321", "100", "3.00"
            )


if __name__ == "__main__":
    unittest.main()
