import unittest
from decimal import Decimal
from unittest.mock import patch

import server


class OrderHistoryTests(unittest.TestCase):
    def make_record(self, order_id="101", category="canceled", executed="0"):
        amount = "2"
        rest = str(float(amount) - float(executed))
        percent = float(executed) / float(amount) * 100
        return {
            "order": {
                "id": int(order_id),
                "orderType": "buyLimitOrder",
                "currencyPair": "LTC-USDT",
                "price": 80,
                "amount": float(amount),
                "rest": float(rest),
                "totalAmount": 0,
                "status": "closed",
                "createDate": "2026-12-19T05:51:06.355Z",
                "isArchived": True,
                "executionPercent": percent,
            },
            "closeDate": "2026-12-19T06:03:32.905Z",
            "sum": float(executed),
            "targetSum": 0,
            "targetFee": 0,
            "realPrice": 80,
            "guid": "lbo" + str(order_id),
        }

    def empty_state(self):
        return {
            "initialized": True,
            "open": {},
            "pending": {},
            "closed": [],
            "history_records": {},
            "progress_notifications": [],
            "updated_at": None,
        }

    def apply(self, record, category):
        with patch.object(server, "orders_state", self.empty_state()), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            result = server.process_order_history("Bynex", category, record)
            state = server.orders_state
            return result, state

    def test_canceled_without_execution_is_confirmed_by_history(self):
        result, state = self.apply(self.make_record(executed="0"), "canceled")

        self.assertEqual(result["exchange_name"], "Bynex")
        self.assertEqual(result["history_category"], "canceled")
        self.assertEqual(result["final_status"], "Отменён без исполнения")
        self.assertEqual(Decimal(result["executed_amount"]), Decimal("0"))
        self.assertTrue(result["notification_sent"])
        self.assertEqual(len(state["history_records"]), 1)

    def test_partial_cancellation_is_confirmed_and_not_notified(self):
        with patch.object(server, "orders_state", self.empty_state()), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications") as retry:
            result = server.process_order_history(
                "Bynex", "canceled", self.make_record(executed="0.5")
            )

        self.assertEqual(result["final_status"], "Частично исполнен, остаток отменён")
        self.assertEqual(result["executed_amount"], "0.5")
        self.assertEqual(result["remaining_amount"], "1.5")
        self.assertTrue(result["notification_sent"])
        retry.assert_not_called()

    def test_historical_partly_completed_order_is_not_notified(self):
        with patch.object(server, "orders_state", self.empty_state()), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications") as retry:
            result = server.process_order_history(
                "Bynex", "partlyCompleted", self.make_record(executed="0.5")
            )

        self.assertEqual(result["history_category"], "partlyCompleted")
        self.assertEqual(result["final_status"], "Частично исполнен, остаток закрыт")
        self.assertTrue(result["notification_sent"])
        retry.assert_not_called()

    def test_tracked_order_close_is_notified_after_history_confirmation(self):
        state = self.empty_state()
        state["pending"]["Bynex:101"] = {
            "id": "101",
            "exchange_name": "Bynex",
            "pair": "LTC-USDT",
            "order_type": "buyLimitOrder",
            "amount": "2",
            "rest": "1.5",
            "executed_amount": "0.5",
            "state": "pending_verification",
        }
        with (
            patch.object(server, "orders_state", state),
            patch.object(server, "persist_orders_state"),
            patch.object(server, "retry_order_notifications") as retry,
        ):
            result = server.process_order_history(
                "Bynex", "partlyCompleted", self.make_record(executed="0.5")
            )

        self.assertFalse(result["notification_sent"])
        retry.assert_called_once()

    def test_completed_uses_completed_category(self):
        result, _ = self.apply(self.make_record(executed="2"), "completed")

        self.assertEqual(result["history_category"], "completed")
        self.assertEqual(result["final_status"], "Исполнен полностью")
        self.assertEqual(result["execution_percent"], "100.00")

    def test_duplicate_history_record_is_idempotent(self):
        state = self.empty_state()
        record = self.make_record()
        with patch.object(server, "orders_state", state), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            first = server.process_order_history("Bynex", "canceled", record)
            second = server.process_order_history("Bynex", "canceled", record)

        self.assertEqual(first["id"], second["id"])
        self.assertEqual(len(state["history_records"]), 1)
        self.assertEqual(len(state["closed"]), 1)

    def test_conflicting_categories_do_not_replace_confirmed_result(self):
        state = self.empty_state()
        with patch.object(server, "orders_state", state), \
             patch.object(server, "persist_orders_state"), \
             patch.object(server, "retry_order_notifications"):
            first = server.process_order_history(
                "Bynex", "canceled", self.make_record(executed="0")
            )
            second = server.process_order_history(
                "Bynex", "completed", self.make_record(executed="2")
            )

        self.assertEqual(second["final_status"], first["final_status"])
        self.assertTrue(state["closed"][0]["history_conflict"])
        self.assertEqual(len(state["history_records"]), 2)

    def test_transactions_do_not_determine_close_reason(self):
        state = self.empty_state()
        state["pending"]["Bynex:101"] = {
            "id": "101",
            "exchange_name": "Bynex",
            "amount": "2",
            "state": "pending_verification",
        }
        with patch.object(server, "orders_state", state), \
             patch.object(server, "persist_orders_state"):
            result = server.process_order_transactions(
                "101", [{"amount": "2"}]
            )

        self.assertEqual(result["state"], "pending_verification")
        self.assertEqual(result["transaction_count"], 1)
        self.assertEqual(state["closed"], [])

    def test_open_order_contains_exchange_name_and_exchange_qualified_key(self):
        state = self.empty_state()
        state["initialized"] = False
        with patch.object(server, "orders_state", state), \
             patch.object(server, "persist_orders_state"):
            server.accept_open_orders_snapshot([{
                "id": 101,
                "currencyPair": "LTC-USDT",
                "orderType": "buyLimitOrder",
                "price": 80,
                "amount": 2,
                "rest": 2,
                "executionPercent": 0,
            }])

        self.assertIn("Bynex:101", state["open"])
        self.assertEqual(state["open"]["Bynex:101"]["exchange_name"], "Bynex")


if __name__ == "__main__":
    unittest.main()
