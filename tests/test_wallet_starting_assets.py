import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import server


class WalletStartingAssetsTests(unittest.TestCase):
    def wallet_state(self, assets, age_seconds=0):
        received_at = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
        return {"assets": assets, "received_at": received_at.isoformat()}

    def test_includes_balance_and_reserved_order_funds(self):
        state = self.wallet_state([
            {"currency": "LTC", "balance": 2.5, "ordersAmount": 7.0},
            {"currency": "USDT", "balance": 0, "ordersAmount": 100.0},
            {"currency": "DOGE", "balance": 10.0, "ordersAmount": 0},
        ])
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets({"wallet_sync_enabled": True}),
                [{"currency": "LTC", "amount": 9.5}, {"currency": "USDT", "amount": 100.0}],
            )

    def test_applies_per_currency_disable_and_amount_override(self):
        state = self.wallet_state([
            {"currency": "LTC", "balance": 2.5, "ordersAmount": 7.0},
            {"currency": "BYN", "balance": 30.0, "ordersAmount": 0},
        ])
        arb = {
            "wallet_sync_enabled": True,
            "wallet_asset_overrides": {
                "LTC": {"enabled": True, "amount": 1.25},
                "BYN": {"enabled": False},
            },
        }
        with patch.object(server, "wallet_assets_state", state):
            self.assertEqual(
                server.resolve_starting_assets(arb),
                [{"currency": "LTC", "amount": 1.25}],
            )

    def test_stale_wallet_data_is_not_used(self):
        state = self.wallet_state([
            {"currency": "LTC", "balance": 2.5, "ordersAmount": 0},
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

    def test_config_enables_wallet_sync_by_default_and_preserves_overrides(self):
        config = server.validate_config({
            "cards": [{"id": "1", "pair": "USDT-BYN"}],
            "arbitrage": {
                "wallet_asset_overrides": {
                    "LTC": {"enabled": False},
                    "USD": {"enabled": True, "amount": 12.5},
                },
            },
        })
        self.assertTrue(config["arbitrage"]["wallet_sync_enabled"])
        self.assertEqual(
            config["arbitrage"]["wallet_asset_overrides"],
            {
                "LTC": {"enabled": False},
                "USD": {"enabled": True, "amount": 12.5},
            },
        )


if __name__ == "__main__":
    unittest.main()
