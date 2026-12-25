import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import server


class WalletStartingAssetsTests(unittest.TestCase):
    def wallet_state(self, assets, age_seconds=0):
        received_at = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
        return {"assets": assets, "received_at": received_at.isoformat()}

    def test_uses_precalculated_total_for_only_usd_usdt_byn(self):
        state = self.wallet_state([
            {"currency": "USD", "balance": 10.0, "ordersAmount": 5.0, "total": 14.25},
            {"currency": "USDT", "balance": 8.0, "ordersAmount": 2.0, "total": 7.5},
            {"currency": "BYN", "balance": 100.0, "ordersAmount": 20.0, "total": 110.0},
            {"currency": "LTC", "balance": 2.5, "ordersAmount": 7.0, "total": 9.5},
        ])
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets({"wallet_sync_enabled": True}),
                [
                    {"currency": "USD", "amount": 14.25},
                    {"currency": "USDT", "amount": 7.5},
                    {"currency": "BYN", "amount": 110.0},
                ],
            )

    def test_skips_currency_when_total_is_below_its_minimum(self):
        state = self.wallet_state([
            {"currency": "USDT", "balance": 10.0, "ordersAmount": 0.0, "total": 10.0},
            {"currency": "BYN", "balance": 150.0, "ordersAmount": 0.0, "total": 150.0},
        ])
        arb = {
            "wallet_sync_enabled": True,
            "wallet_asset_minimums": {"USD": 0, "USDT": 20, "BYN": 100},
        }
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets(arb),
                [{"currency": "BYN", "amount": 150.0}],
            )

    def test_includes_currency_when_total_equals_minimum(self):
        state = self.wallet_state([
            {"currency": "USDT", "balance": 20.0, "ordersAmount": 0.0, "total": 20.0},
        ])
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets({
                    "wallet_sync_enabled": True,
                    "wallet_asset_minimums": {"USDT": 20},
                }),
                [{"currency": "USDT", "amount": 20.0}],
            )

    def test_stale_wallet_data_is_not_used(self):
        state = self.wallet_state([
            {"currency": "USD", "total": 25.0},
        ], age_seconds=181)
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets({"wallet_sync_enabled": True}),
                [],
            )

    def test_manual_assets_remain_available_when_wallet_sync_is_disabled(self):
        manual = [{"currency": "BYN", "amount": 15.0}]
        self.assertEqual(
            server.resolve_starting_assets({
                "wallet_sync_enabled": False,
                "starting_assets": manual,
            }),
            manual,
        )

    def test_auto_execution_is_disabled_by_default(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {"enabled": True},
        })
        self.assertTrue(config["arbitrage"]["enabled"])
        self.assertFalse(config["arbitrage"]["auto_execution_enabled"])

    def test_auto_execution_flag_is_persisted_in_validated_config(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {
                "enabled": True,
                "auto_execution_enabled": True,
            },
        })
        self.assertTrue(config["arbitrage"]["auto_execution_enabled"])

    def test_config_preserves_three_currency_minimums(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {
                "wallet_asset_minimums": {
                    "USD": 50,
                    "USDT": 20,
                    "BYN": 100,
                    "LTC": 1,
                },
            },
        })
        self.assertTrue(config["arbitrage"]["wallet_sync_enabled"])
        self.assertEqual(
            config["arbitrage"]["wallet_asset_minimums"],
            {"USD": 50.0, "USDT": 20.0, "BYN": 100.0},
        )


if __name__ == "__main__":
    unittest.main()
