import unittest

import server


class ArbitrageThresholdTests(unittest.TestCase):
    def setUp(self):
        self.route = {"currency": "USDT", "margin": 0.4, "profit": 0.8}

    def test_and_requires_both_margin_and_currency_profit(self):
        arb = {
            "min_margin": 0.3,
            "min_profit_by_currency": {"USDT": 1.0},
            "threshold_logic": "and",
        }
        self.assertFalse(server.arbitrage_route_meets_threshold(self.route, arb))
        arb["min_profit_by_currency"]["USDT"] = 0.5
        self.assertTrue(server.arbitrage_route_meets_threshold(self.route, arb))

    def test_or_accepts_either_margin_or_currency_profit(self):
        arb = {
            "min_margin": 0.5,
            "min_profit_by_currency": {"USDT": 0.5},
            "threshold_logic": "or",
        }
        self.assertTrue(server.arbitrage_route_meets_threshold(self.route, arb))
        arb["min_profit_by_currency"]["USDT"] = 1.0
        self.assertFalse(server.arbitrage_route_meets_threshold(self.route, arb))

    def test_profit_threshold_is_selected_by_start_currency(self):
        arb = {
            "min_margin": 0.3,
            "min_profit_by_currency": {"USDT": 1.0, "BYN": 0.1},
            "threshold_logic": "and",
        }
        self.assertFalse(server.arbitrage_route_meets_threshold(self.route, arb))
        byn_route = {**self.route, "currency": "BYN", "profit": 0.2}
        self.assertTrue(server.arbitrage_route_meets_threshold(byn_route, arb))

    def test_invalid_non_finite_route_values_do_not_qualify(self):
        route = {**self.route, "profit": float("nan")}
        self.assertFalse(server.arbitrage_route_meets_threshold(
            route, {"min_margin": 0.3, "threshold_logic": "and"}
        ))

    def test_config_validates_threshold_logic_and_currency_profit(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {
                "threshold_logic": "or",
                "min_profit_by_currency": {"USDT": 2.5, "BYN": 0.3},
            },
        })
        self.assertEqual(config["arbitrage"]["threshold_logic"], "or")
        self.assertEqual(config["arbitrage"]["min_profit_by_currency"]["USDT"], 2.5)
        self.assertEqual(config["arbitrage"]["min_profit_by_currency"]["BYN"], 0.3)

    def test_config_rejects_negative_minimum_profit(self):
        with self.assertRaises(ValueError):
            server.validate_config({
                "cards": [{"id": "1", "pair": "USDT-BYN"}],
                "arbitrage": {
                    "min_profit_by_currency": {"USDT": -0.1},
                },
            })

    def test_config_rejects_unknown_threshold_logic(self):
        with self.assertRaises(ValueError):
            server.validate_config({
                "cards": [{"id": "1", "pair": "USDT-BYN"}],
                "arbitrage": {"threshold_logic": "xor"},
            })


if __name__ == "__main__":
    unittest.main()
