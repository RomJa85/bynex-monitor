import unittest
import tempfile
from pathlib import Path
from unittest.mock import patch

import server


class TelegramNotificationSettingsTests(unittest.TestCase):
    def test_all_six_notification_types_are_enabled_by_default(self):
        self.assertEqual(
            server.DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS,
            {
                "price_control": True,
                "arbitrage": True,
                "order_closed": True,
                "order_progress": True,
                "balance_snapshot": True,
                "balance_warning": True,
            },
        )

    def test_partial_settings_keep_missing_types_enabled(self):
        settings = server.validate_telegram_notification_settings({
            "price_control": False,
        })
        self.assertFalse(settings["price_control"])
        self.assertTrue(settings["arbitrage"])
        self.assertTrue(settings["order_closed"])
        self.assertTrue(settings["order_progress"])
        self.assertTrue(settings["balance_snapshot"])
        self.assertTrue(settings["balance_warning"])

    def test_non_boolean_value_is_rejected(self):
        with self.assertRaises(ValueError):
            server.validate_telegram_notification_settings({
                "arbitrage": "false",
            })

    def test_unknown_setting_is_rejected(self):
        with self.assertRaises(ValueError):
            server.validate_telegram_notification_settings({
                "manual_test": False,
            })

    def test_settings_are_persisted_and_loaded_with_defaults(self):
        with tempfile.TemporaryDirectory() as directory:
            settings_path = Path(directory) / "telegram_notifications.json"
            with patch.object(server, "TELEGRAM_NOTIFICATIONS_FILE", str(settings_path)):
                server.atomic_write_json(str(settings_path), {
                    "arbitrage": False,
                    "balance_warning": False,
                })
                loaded = server.load_telegram_notification_settings()

        self.assertFalse(loaded["arbitrage"])
        self.assertFalse(loaded["balance_warning"])
        self.assertTrue(loaded["price_control"])
        self.assertTrue(loaded["order_closed"])
        self.assertTrue(loaded["order_progress"])
        self.assertTrue(loaded["balance_snapshot"])

    def test_balance_notification_kinds_map_to_independent_settings(self):
        original = server.telegram_notification_settings
        try:
            server.telegram_notification_settings = {
                **server.DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS,
                "balance_snapshot": False,
                "balance_warning": True,
            }
            self.assertFalse(server.balance_history_notification_enabled("snapshot"))
            self.assertTrue(server.balance_history_notification_enabled("warning"))
        finally:
            server.telegram_notification_settings = original


if __name__ == "__main__":
    unittest.main()
