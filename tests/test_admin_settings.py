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


if __name__ == "__main__":
    unittest.main()
