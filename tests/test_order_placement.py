import unittest
from decimal import Decimal, ROUND_HALF_UP

from order_placement import (
    MIN_BASE_AMOUNT,
    calculate_buy_quote_budget,
    normalize_order_request,
    prepare_bynex_payload,
)


class OrderPlacementRulesTests(unittest.TestCase):
    def test_price_precision_depends_on_base_currency(self):
        self.assertEqual(
            normalize_order_request("USDT-BYN", "BUY", "3.07278", "10")["price"],
            "3.07278",
        )
        self.assertEqual(
            normalize_order_request("ETH-USDT", "SELL", "1400.25", "0.01")["price"],
            "1400.25",
        )
        with self.assertRaisesRegex(ValueError, "не более 5"):
            normalize_order_request("USDT-BYN", "BUY", "3.072781", "10")
        with self.assertRaisesRegex(ValueError, "не более 2"):
            normalize_order_request("ETH-USDT", "BUY", "1400.251", "10")
        with self.assertRaisesRegex(ValueError, "не более 2"):
            normalize_order_request("ETH-USDT", "BUY", "1400.250", "10")

    def test_supported_pairs_and_minimums(self):
        self.assertEqual(len(MIN_BASE_AMOUNT), 5)
        self.assertEqual(MIN_BASE_AMOUNT["USDT"], Decimal("1"))
        self.assertEqual(MIN_BASE_AMOUNT["ETH"], Decimal("0.001"))
        self.assertEqual(MIN_BASE_AMOUNT["LTC"], Decimal("0.1"))
        self.assertEqual(MIN_BASE_AMOUNT["BTC"], Decimal("0.0001"))
        self.assertEqual(MIN_BASE_AMOUNT["SOL"], Decimal("0.01"))

    def test_buy_converts_quote_budget_with_taker_fee(self):
        request = normalize_order_request("USDT-BYN", "BUY", "3.07278", "996.67")
        payload = prepare_bynex_payload(
            request, available_base="0", available_quote="996.67"
        )
        self.assertEqual(payload["currencyPair"], "USDT-BYN")
        self.assertEqual(payload["orderType"], "buyLimitOrder")
        self.assertEqual(payload["price"], "3.07278")
        expected = Decimal("996.67") / (Decimal("3.07278") * Decimal("1.0025"))
        self.assertEqual(Decimal(payload["amount"]), expected)
        self.assertLessEqual(
            Decimal(payload["amount"]) * Decimal(payload["price"]) * Decimal("1.0025"),
            Decimal("996.67"),
        )

    def test_sell_passes_base_amount_and_price_unchanged(self):
        request = normalize_order_request("LTC-USDT", "SELL", "85.12", "0.5")
        payload = prepare_bynex_payload(
            request, available_base="0.5", available_quote="0"
        )
        self.assertEqual(payload, {
            "amount": "0.5",
            "currencyPair": "LTC-USDT",
            "orderType": "sellLimitOrder",
            "price": "85.12",
        })

    def test_crypto_base_amounts_are_rounded_to_eight_decimals(self):
        request = normalize_order_request(
            "ETH-USDT", "SELL", "1400.25", "0.12500000374470385"
        )
        payload = prepare_bynex_payload(
            request, available_base="1", available_quote="0"
        )
        self.assertEqual(payload["amount"], "0.125")

    def test_normalized_request_contains_final_base_amount(self):
        sell = normalize_order_request(
            "ETH-USDT", "SELL", "1400.25", "0.12500000374470385"
        )
        self.assertEqual(sell["base_amount"], "0.125")

        buy = normalize_order_request("BTC-USDT", "BUY", "90000.00", "100")
        expected = (
            Decimal("100") / (Decimal("90000") * Decimal("1.0025"))
        ).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_UP)
        self.assertEqual(buy["base_amount"], format(expected, "f"))

    def test_payload_uses_precalculated_base_amount_without_recalculation(self):
        request = normalize_order_request("BTC-USDT", "BUY", "90000.00", "100")
        request["base_amount"] = "0.0011"
        payload = prepare_bynex_payload(
            request, available_base="0", available_quote="100"
        )
        self.assertEqual(payload["amount"], "0.0011")

    def test_buy_rounding_never_exceeds_entered_quote_budget(self):
        request = normalize_order_request("BTC-USDT", "BUY", "12345.67", "100")
        base_amount = Decimal(request["base_amount"])
        quote_cost = base_amount * Decimal(request["price"]) * Decimal("1.0025")
        self.assertLessEqual(quote_cost, Decimal("100"))
        self.assertEqual(request["base_amount"], "0.0080798")

    def test_buy_base_amount_is_rounded_after_fee_conversion(self):
        request = normalize_order_request("BTC-USDT", "BUY", "90000.00", "100")
        payload = prepare_bynex_payload(
            request, available_base="0", available_quote="100"
        )
        expected = (Decimal("100") / (Decimal("90000") * Decimal("1.0025"))).quantize(
            Decimal("0.00000001"), rounding=ROUND_HALF_UP
        )
        self.assertEqual(Decimal(payload["amount"]), expected)

    def test_minimum_is_checked_after_base_amount_rounding(self):
        request = normalize_order_request(
            "SOL-USDT", "SELL", "120.00", "0.009999994"
        )
        with self.assertRaisesRegex(ValueError, "Минимальный размер"):
            prepare_bynex_payload(
                request, available_base="1", available_quote="0"
            )

    def test_minimum_checked_after_buy_conversion(self):
        with self.assertRaisesRegex(ValueError, "Минимальный размер"):
            normalize_order_request("ETH-USDT", "BUY", "1000.00", "1")

    def test_sell_cannot_exceed_available_base_balance(self):
        request = normalize_order_request("SOL-USDT", "SELL", "120.00", "0.02")
        with self.assertRaisesRegex(ValueError, "Недостаточно доступного баланса SOL"):
            prepare_bynex_payload(
                request, available_base="0.01", available_quote="0"
            )

    def test_buy_cannot_exceed_available_quote_balance(self):
        request = normalize_order_request("BTC-USDT", "BUY", "90000.00", "100")
        with self.assertRaisesRegex(ValueError, "Недостаточно доступного баланса USDT"):
            prepare_bynex_payload(
                request, available_base="0", available_quote="99"
            )

    def test_invalid_side_pair_and_non_finite_values_are_rejected(self):
        with self.assertRaises(ValueError):
            normalize_order_request("DOGE-USDT", "BUY", "1", "10")
        with self.assertRaises(ValueError):
            normalize_order_request("ETH-USDT", "MARKET", "1", "10")
        with self.assertRaises(ValueError):
            normalize_order_request("ETH-USDT", "BUY", "NaN", "10")


if __name__ == "__main__":
    unittest.main()
