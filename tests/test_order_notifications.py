import unittest
from datetime import datetime
from unittest.mock import patch

import server


class OrderNotificationTests(unittest.TestCase):
    def make_order(self, order_id, executed_amount, final_status, amount="2"):
        return {
            "id": order_id,
            "pair": "LTC-USDT",
            "side": "Покупка",
            "price": "80",
            "amount": amount,
            "executed_amount": executed_amount,
            "execution_percent": "100.00" if executed_amount == amount else "62.50",
            "final_status": final_status,
            "closed_at": "2026-12-02T17:19:00+00:00",
            "notification_sent": False,
        }

    def run_notification_retry(self, closed_orders, progress_events=None):
        state = {
            "closed": closed_orders,
            "progress_notifications": progress_events or [],
        }
        with patch.object(server, "orders_state", state), \
             patch.object(server, "orders_notification_inflight", set()), \
             patch.object(server, "persist_orders_state") as persist, \
             patch.object(server, "send_telegram_message", return_value=True) as send:
            server.retry_order_notifications()
        return state, send, persist

    def test_fully_executed_order_sends_notification(self):
        order = self.make_order("full-1", "2", "Исполнен полностью")
        state, send, _ = self.run_notification_retry([order])

        send.assert_called_once()
        self.assertIn("Исполнен полностью", send.call_args.args[0])
        self.assertTrue(state["closed"][0]["notification_sent"])

    def test_partially_executed_then_cancelled_order_is_not_notified(self):
        order = self.make_order(
            "partial-1", "1.25", "Частично исполнен, остаток отменён"
        )
        order["history_category"] = "canceled"
        state, send, persist = self.run_notification_retry([order])

        send.assert_not_called()
        self.assertTrue(state["closed"][0]["notification_sent"])
        persist.assert_called_once()

    def test_cancelled_without_execution_is_not_sent_and_marked_processed(self):
        order = self.make_order("cancelled-1", "0", "Отменён без исполнения")
        state, send, persist = self.run_notification_retry([order])

        send.assert_not_called()
        self.assertTrue(state["closed"][0]["notification_sent"])
        persist.assert_called_once()

    def test_progress_notifications_remain_enabled(self):
        cancelled = self.make_order("cancelled-2", "0", "Отменён без исполнения")
        progress = {
            "event_id": "progress-1",
            "pair": "LTC-USDT",
            "side": "Покупка",
            "price": "80",
            "amount": "2",
            "executed_amount": "0.5",
            "execution_percent": "25",
            "rest": "1.5",
            "notification_sent": False,
        }
        state, send, _ = self.run_notification_retry([cancelled], [progress])

        send.assert_called_once()
        self.assertIn("Изменение исполнения ордера BYNEX", send.call_args.args[0])
        self.assertTrue(state["progress_notifications"][0]["notification_sent"])

    def test_saving_preferences_discards_disabled_order_backlog(self):
        closed = self.make_order("pending-closed", "2", "Исполнен полностью")
        progress = {
            "event_id": "pending-progress",
            "notification_sent": False,
        }
        state = {"closed": [closed], "progress_notifications": [progress]}
        enabled = lambda kind: kind == "order_progress"
        with patch.object(server, "orders_state", state), \
             patch.object(server, "telegram_notification_enabled", side_effect=enabled), \
             patch.object(server, "persist_orders_state") as persist:
            server.discard_disabled_order_notifications()

        self.assertTrue(state["closed"][0]["notification_sent"])
        self.assertFalse(state["progress_notifications"][0]["notification_sent"])
        persist.assert_called_once()

    def test_disabled_order_closed_notification_is_processed_without_sending(self):
        order = self.make_order("full-disabled", "2", "Исполнен полностью")
        with patch.object(server, "telegram_notification_enabled", return_value=False):
            state, send, persist = self.run_notification_retry([order])

        send.assert_not_called()
        self.assertTrue(state["closed"][0]["notification_sent"])
        persist.assert_called_once()

    def test_disabling_after_queue_selection_prevents_inflight_order_send(self):
        order = self.make_order("full-inflight", "2", "Исполнен полностью")
        # First check queues the event; the second check happens immediately before send.
        with patch.object(server, "telegram_notification_enabled", side_effect=[True, False]):
            state, send, _ = self.run_notification_retry([order])

        send.assert_not_called()
        self.assertTrue(state["closed"][0]["notification_sent"])

    def test_order_closed_and_progress_preferences_are_independent(self):
        order = self.make_order("full-independent", "2", "Исполнен полностью")
        progress = {
            "event_id": "progress-independent",
            "pair": "LTC-USDT",
            "side": "Покупка",
            "price": "80",
            "amount": "2",
            "executed_amount": "0.5",
            "execution_percent": "25",
            "rest": "1.5",
            "notification_sent": False,
        }
        enabled = lambda kind: kind == "order_progress"
        with patch.object(server, "telegram_notification_enabled", side_effect=enabled):
            state, send, _ = self.run_notification_retry([order], [progress])

        send.assert_called_once()
        self.assertIn("Изменение исполнения ордера BYNEX", send.call_args.args[0])
        self.assertTrue(state["closed"][0]["notification_sent"])
        self.assertTrue(state["progress_notifications"][0]["notification_sent"])

    def test_volume_formatting_matches_agreed_precision_without_rounding(self):
        self.assertEqual(server.format_order_volume("2"), "2.00")
        self.assertEqual(server.format_order_volume("2.0000"), "2.00")
        self.assertEqual(server.format_order_volume("1.8093635100"), "1.80936351")
        self.assertEqual(server.format_order_volume("1.5000"), "1.5")
        self.assertEqual(server.format_order_volume("1.234567891234"), "1.234567891234")

    def test_notification_date_uses_local_timezone_and_requested_format(self):
        order = self.make_order("full-2", "2", "Исполнен полностью")
        message = server.order_notification_text(order)
        local_time = datetime.fromisoformat(order["closed_at"]).astimezone()
        expected = local_time.strftime("%d-%m-%Y %H:%M")

        self.assertIn("Закрыт: " + expected, message)
        self.assertRegex(expected, r"^\d{2}-\d{2}-\d{4} \d{2}:\d{2}$")


if __name__ == "__main__":
    unittest.main()
