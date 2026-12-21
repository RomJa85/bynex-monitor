import tempfile
import unittest
from pathlib import Path

from bridge_command_channel import BridgeCommandStore, validate_command


class BridgeOrderPlacementCommandTests(unittest.TestCase):
    def test_balance_command_is_pair_allow_list_only(self):
        self.assertEqual(
            validate_command("orders.balance", {"pair": "ETH-USDT", "source": "manual"}),
            {"pair": "ETH-USDT", "source": "manual"},
        )
        with self.assertRaises(ValueError):
            validate_command("orders.balance", {"pair": "DOGE-USDT", "source": "manual"})

    def test_buy_command_validates_quote_currency_and_minimum_base_amount(self):
        params = {
            "request_id": "12345678-1234-1234-1234-123456789abc",
            "exchange_name": "Bynex",
            "pair": "USDT-BYN",
            "side": "BUY",
            "price": "3.07278",
            "base_amount": "324.36",
            "amount_currency": "BYN",
            "taker_fee": "0.0025",
            "min_base_amount": "1",
            "price_decimals": 5,
            "source": "manual",
        }
        normalized = validate_command("orders.place", params)
        self.assertEqual(normalized["side"], "BUY")
        self.assertEqual(normalized["amount_currency"], "BYN")

    def test_buy_below_minimum_is_rejected_after_fee_conversion(self):
        params = {
            "request_id": "12345678-1234-1234-1234-123456789abc",
            "exchange_name": "Bynex",
            "pair": "ETH-USDT",
            "side": "BUY",
            "price": "1000.00",
            "base_amount": "0.00099999",
            "amount_currency": "USDT",
            "taker_fee": "0.0025",
            "min_base_amount": "0.001",
            "price_decimals": 2,
            "source": "manual",
        }
        with self.assertRaisesRegex(ValueError, "minimum"):
            validate_command("orders.place", params)

    def test_sell_amount_is_base_and_must_meet_minimum(self):
        params = {
            "request_id": "12345678-1234-1234-1234-123456789abc",
            "exchange_name": "Bynex",
            "pair": "LTC-USDT",
            "side": "SELL",
            "price": "85.12",
            "base_amount": "0.1",
            "amount_currency": "LTC",
            "taker_fee": "0.0025",
            "min_base_amount": "0.1",
            "price_decimals": 2,
            "source": "manual",
        }
        self.assertEqual(validate_command("orders.place", params)["base_amount"], "0.1")
        params["base_amount"] = "0.099"
        with self.assertRaises(ValueError):
            validate_command("orders.place", params)

    def test_order_placement_request_id_deduplicates_queue_insert(self):
        params = {
            "request_id": "12345678-1234-1234-1234-123456789abc",
            "exchange_name": "Bynex",
            "pair": "ETH-USDT",
            "side": "SELL",
            "price": "1400.25",
            "base_amount": "0.01",
            "amount_currency": "ETH",
            "taker_fee": "0.0025",
            "min_base_amount": "0.001",
            "price_decimals": 2,
            "source": "manual",
        }
        with tempfile.TemporaryDirectory() as directory:
            store = BridgeCommandStore(str(Path(directory) / "commands.sqlite"))
            first = store.enqueue_order_placement(params)
            second = store.enqueue_order_placement(params)
            self.assertEqual(first["command_id"], second["command_id"])
            self.assertEqual(first["seq"], second["seq"])
            changed = dict(params, price="1400.26")
            with self.assertRaisesRegex(ValueError, "already used"):
                store.enqueue_order_placement(changed)


if __name__ == "__main__":
    unittest.main()
