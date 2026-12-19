import json
import os
import tempfile
import unittest
from unittest.mock import patch

import admin_settings


class AdminSettingsTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.settings_path = os.path.join(self.temp_dir.name, "server_settings.json")
        self.path_patch = patch.object(admin_settings, "SETTINGS_FILE", self.settings_path)
        self.path_patch.start()

    def tearDown(self):
        self.path_patch.stop()
        self.temp_dir.cleanup()

    def test_defaults_are_valid(self):
        self.assertEqual(
            admin_settings.validate_settings(admin_settings.DEFAULT_SETTINGS),
            admin_settings.DEFAULT_SETTINGS,
        )

    def test_extension_origin_default_and_normalization(self):
        expected = "chrome-extension://diggegcfchlaegeigkbhleklhhmgcmlh"
        self.assertEqual(admin_settings.DEFAULT_SETTINGS["server"]["extension_origin"], expected)
        self.assertEqual(admin_settings.normalize_extension_origin("diggegcfchlaegeigkbhleklhhmgcmlh"), expected)
        self.assertEqual(admin_settings.normalize_extension_origin(expected), expected)

    def test_rejects_invalid_extension_origins(self):
        for value in (
            "chrome-extension://not-an-extension-id",
            "chrome-extension://diggegcfchlaegeigkbhleklhhmgcmlh/path",
            "https://example.com",
            "chrome-extension://abcdefghijklmnopqrstuvwxyzaaaaaaa",
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    admin_settings.normalize_extension_origin(value)

    def test_saved_extension_origin_is_persisted_and_wins_over_environment(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["server"]["extension_origin"] = "chrome-extension://diggegcfchlaegeigkbhleklhhmgcmlh"
        saved = admin_settings.save_settings(candidate)
        loaded, exists = admin_settings.load_settings()
        self.assertTrue(exists)
        self.assertEqual(loaded["server"]["extension_origin"], saved["server"]["extension_origin"])
        self.assertEqual(
            admin_settings.resolve_extension_origin(
                loaded, exists, "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            ),
            saved["server"]["extension_origin"],
        )

    def test_environment_origin_is_used_only_before_settings_file_exists(self):
        environment_origin = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        self.assertEqual(
            admin_settings.resolve_extension_origin(
                admin_settings.DEFAULT_SETTINGS, False, environment_origin
            ),
            environment_origin,
        )

    def test_order_history_days_setting(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        self.assertEqual(candidate["bridge"]["order_history_days"], 7)
        candidate["bridge"]["order_history_days"] = 14
        saved = admin_settings.validate_settings(candidate)
        self.assertEqual(saved["bridge"]["order_history_days"], 14)
        for invalid in (0, 31, True, 7.5):
            candidate["bridge"]["order_history_days"] = invalid
            with self.assertRaises(ValueError):
                admin_settings.validate_settings(candidate)

    def test_order_history_page_size_setting(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        self.assertEqual(candidate["bridge"]["order_history_page_size"], 50)
        candidate["bridge"]["order_history_page_size"] = 100
        saved = admin_settings.validate_settings(candidate)
        self.assertEqual(saved["bridge"]["order_history_page_size"], 100)
        for invalid in (9, 101, True, 50.5):
            candidate["bridge"]["order_history_page_size"] = invalid
            with self.assertRaises(ValueError):
                admin_settings.validate_settings(candidate)

    def test_rejects_boolean_for_integer_setting(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["bridge"]["orders_interval_ms"] = True
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)

    def test_rejects_out_of_range_setting(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["bridge"]["orders_interval_ms"] = 1
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)

    def test_rejects_unknown_bridge_setting(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["bridge"]["arbitrary"] = 1
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)

    def test_save_and_load_increment_revision(self):
        saved = admin_settings.save_settings(admin_settings.DEFAULT_SETTINGS)
        self.assertEqual(saved["revision"], 1)
        loaded, exists = admin_settings.load_settings()
        self.assertTrue(exists)
        self.assertEqual(loaded, saved)

    def test_corrupt_file_requires_explicit_recovery(self):
        with open(self.settings_path, "w", encoding="utf-8") as file:
            file.write("{broken")
        with self.assertRaises(ValueError):
            admin_settings.load_settings()
        with self.assertRaises(ValueError):
            admin_settings.save_settings(admin_settings.DEFAULT_SETTINGS)
        recovered = admin_settings.save_settings(
            admin_settings.DEFAULT_SETTINGS, allow_recovery=True
        )
        self.assertEqual(recovered["revision"], 1)
        loaded, exists = admin_settings.load_settings()
        self.assertTrue(exists)
        self.assertEqual(loaded, recovered)


    def test_archive_defaults_keep_history_indefinitely(self):
        settings = admin_settings.validate_settings(admin_settings.DEFAULT_SETTINGS)
        self.assertTrue(settings["arbitrage_archive"]["enabled"])
        self.assertFalse(settings["arbitrage_archive"]["auto_cleanup"])
        self.assertEqual(settings["arbitrage_archive"]["retention_days"], 0)

    def test_rejects_invalid_archive_retention_and_cleanup_settings(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["arbitrage_archive"]["retention_days"] = -1
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["arbitrage_archive"]["auto_cleanup"] = 1
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)

    def test_archive_settings_survive_save_and_load(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["arbitrage_archive"]["sqlite_timeout_seconds"] = 45
        candidate["arbitrage_archive"]["backup_count"] = 7
        admin_settings.save_settings(candidate)
        loaded, exists = admin_settings.load_settings()
        self.assertTrue(exists)
        self.assertEqual(loaded["arbitrage_archive"]["sqlite_timeout_seconds"], 45)
        self.assertEqual(loaded["arbitrage_archive"]["backup_count"], 7)

    def test_server_settings_are_validated_and_persisted(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["server"]["orderbook_max_concurrent"] = 5
        candidate["server"]["diagnostic_journal_backup_count"] = 0
        saved = admin_settings.save_settings(candidate)
        loaded, exists = admin_settings.load_settings()
        self.assertTrue(exists)
        self.assertEqual(loaded["server"]["orderbook_max_concurrent"], 5)
        self.assertEqual(loaded["server"]["diagnostic_journal_backup_count"], 0)

    def test_rejects_out_of_range_server_settings(self):
        candidate = json.loads(json.dumps(admin_settings.DEFAULT_SETTINGS))
        candidate["server"]["orderbook_max_concurrent"] = 0
        with self.assertRaises(ValueError):
            admin_settings.validate_settings(candidate)

if __name__ == "__main__":
    unittest.main()
