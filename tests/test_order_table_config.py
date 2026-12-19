import copy
import unittest

import server


class OrdersClosedLimitConfigTests(unittest.TestCase):
    def candidate(self):
        return copy.deepcopy(server.DEFAULT_CONFIG)

    def test_missing_setting_uses_default(self):
        candidate = self.candidate()
        candidate.pop("orders_closed_limit", None)

        validated = server.validate_config(candidate)

        self.assertEqual(validated["orders_closed_limit"], 50)

    def test_custom_setting_is_preserved(self):
        candidate = self.candidate()
        candidate["orders_closed_limit"] = 125

        validated = server.validate_config(candidate)

        self.assertEqual(validated["orders_closed_limit"], 125)

    def test_minimum_and_maximum_values_are_valid(self):
        for value in (1, 5000):
            with self.subTest(value=value):
                candidate = self.candidate()
                candidate["orders_closed_limit"] = value
                self.assertEqual(
                    server.validate_config(candidate)["orders_closed_limit"],
                    value,
                )

    def test_invalid_values_are_rejected(self):
        for value in (0, -1, 5001, 1.5, True, "50", None):
            with self.subTest(value=value):
                candidate = self.candidate()
                candidate["orders_closed_limit"] = value
                with self.assertRaises(ValueError):
                    server.validate_config(candidate)


if __name__ == "__main__":
    unittest.main()
