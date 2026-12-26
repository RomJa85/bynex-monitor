import unittest
import unittest.mock

import server


class ArbitrageThresholdTests(unittest.TestCase):
    def setUp(self):
        self.route = {"currency": "USDT", "margin": 0.4, "profit": 0.8}

    def test_auto_execution_alone_enables_arbitrage_calculation(self):
        with unittest.mock.patch.object(
            server, "resolve_starting_assets", return_value=[{"currency": "USDT", "amount": 100}]
        ) as resolve_assets, unittest.mock.patch.object(
            server, "calculate_arbitrage_routes", return_value=[self.route]
        ) as calculate:
            result = server.run_server_arbitrage({
                "arbitrage": {
                    "enabled": False,
                    "auto_execution_enabled": True,
                    "fee": 0.1,
                    "min_margin": 0.3,
                }
            }, order_books=[{"pair": "USDT-BYN", "book": {"bids": [], "asks": []}}])

        self.assertEqual(result, [self.route])
        resolve_assets.assert_called_once()
        calculate.assert_called_once()

    def test_arbitrage_calculation_stays_disabled_when_both_switches_are_off(self):
        with unittest.mock.patch.object(
            server, "calculate_arbitrage_routes"
        ) as calculate:
            result = server.run_server_arbitrage({
                "arbitrage": {
                    "enabled": False,
                    "auto_execution_enabled": False,
                }
            }, order_books=[])

        self.assertEqual(result, [])
        calculate.assert_not_called()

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
