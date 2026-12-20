"""Validation and normalization for BYNEX Spot limit-order placement.

This module is deliberately independent from HTTP/Bridge/UI so manual requests
and future server triggers can use the same order preparation rules.
"""
import re
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

SUPPORTED_PAIRS = {
    "USDT-BYN": ("USDT", "BYN"),
    "USDT-USD": ("USDT", "USD"),
    "ETH-USDT": ("ETH", "USDT"),
    "ETH-BYN": ("ETH", "BYN"),
    "ETH-USD": ("ETH", "USD"),
    "LTC-USDT": ("LTC", "USDT"),
    "LTC-BYN": ("LTC", "BYN"),
    "LTC-USD": ("LTC", "USD"),
    "BTC-USDT": ("BTC", "USDT"),
    "BTC-BYN": ("BTC", "BYN"),
    "BTC-USD": ("BTC", "USD"),
    "SOL-USDT": ("SOL", "USDT"),
    "SOL-BYN": ("SOL", "BYN"),
    "SOL-USD": ("SOL", "USD"),
}

MIN_BASE_AMOUNT = {
    "USDT": Decimal("1"),
    "ETH": Decimal("0.001"),
    "LTC": Decimal("0.1"),
    "BTC": Decimal("0.0001"),
    "SOL": Decimal("0.01"),
}
PRICE_DECIMALS = {"USDT": 5, "DEFAULT": 2}
DEFAULT_TAKER_FEE = Decimal("0.0025")
BASE_AMOUNT_DECIMALS = {"ETH": 8, "LTC": 8, "BTC": 8, "SOL": 8}


def _rounded_base_amount(value, base):
    decimals = BASE_AMOUNT_DECIMALS.get(base)
    if decimals is None:
        return value
    quantum = Decimal(1).scaleb(-decimals)
    return value.quantize(quantum, rounding=ROUND_HALF_UP)


def _format_amount(value):
    return format(value, "f").rstrip("0").rstrip(".") if "." in format(value, "f") else format(value, "f")


def _decimal(value, label):
    if isinstance(value, bool):
        raise ValueError(f"{label}: требуется положительное число")
    try:
        number = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, AttributeError):
        raise ValueError(f"{label}: некорректное число") from None
    if not number.is_finite() or number <= 0:
        raise ValueError(f"{label}: значение должно быть конечным и больше нуля")
    return number


def price_precision(pair):
    base, _ = SUPPORTED_PAIRS[pair]
    return PRICE_DECIMALS["USDT"] if base == "USDT" else PRICE_DECIMALS["DEFAULT"]


def pair_rules(pair):
    if pair not in SUPPORTED_PAIRS:
        raise ValueError("Неподдерживаемая торговая пара")
    base, quote = SUPPORTED_PAIRS[pair]
    return {
        "base_currency": base,
        "quote_currency": quote,
        "min_base_amount": format(MIN_BASE_AMOUNT[base], "f"),
        "price_decimals": price_precision(pair),
    }


def normalize_order_request(pair, side, price, amount, source="manual",
                           taker_fee=DEFAULT_TAKER_FEE):
    pair = str(pair or "").upper().strip()
    side = str(side or "").upper().strip()
    source = str(source or "").strip()
    if pair not in SUPPORTED_PAIRS:
        raise ValueError("Неподдерживаемая торговая пара")
    if side not in ("BUY", "SELL"):
        raise ValueError("Допустимы только BUY и SELL")
    if source not in ("manual", "server_trigger"):
        raise ValueError("Недопустимый источник размещения")
    price_text = str(price).strip()
    price_value = _decimal(price_text, "Цена")
    amount_value = _decimal(amount, "Сумма")
    fee = Decimal(str(taker_fee))
    if not fee.is_finite() or fee < 0 or fee >= 1:
        raise ValueError("Некорректная ставка комиссии taker")
    decimals = price_precision(pair)
    if not re.fullmatch(r"\d+(?:\.\d+)?", price_text) or len(price_text.partition(".")[2]) > decimals:
        raise ValueError(f"Для {pair} цена должна содержать не более {decimals} знаков после запятой")
    base, quote = SUPPORTED_PAIRS[pair]
    base_amount = (
        amount_value / (price_value * (Decimal(1) + fee))
        if side == "BUY" else amount_value
    )
    base_amount = _rounded_base_amount(base_amount, base)
    if side == "BUY" and base in BASE_AMOUNT_DECIMALS:
        # Half-up rounding must never make the order exceed the user's QUOTE budget.
        quote_cost = base_amount * price_value * (Decimal(1) + fee)
        if quote_cost > amount_value:
            base_amount -= Decimal(1).scaleb(-BASE_AMOUNT_DECIMALS[base])
    if base_amount < MIN_BASE_AMOUNT[base]:
        raise ValueError(
            f"Минимальный размер ордера для {pair}: {format(MIN_BASE_AMOUNT[base], 'f')} {base}"
        )
    return {
        "exchange_name": "Bynex",
        "pair": pair,
        "side": side,
        "price": format(price_value, "f"),
        "amount": format(amount_value, "f"),
        "base_amount": _format_amount(base_amount),
        "amount_currency": quote if side == "BUY" else base,
        "source": source,
    }


def prepare_bynex_payload(request, available_base, available_quote,
                          taker_fee=DEFAULT_TAKER_FEE):
    """Convert normalized user amount to BYNEX API amount (always BASE units)."""
    pair = request["pair"]
    base, quote = SUPPORTED_PAIRS[pair]
    side = request["side"]
    price = _decimal(request["price"], "Цена")
    base_amount = _decimal(request["base_amount"], "Сумма BASE")
    available_base = Decimal(str(available_base))
    available_quote = Decimal(str(available_quote))
    fee = _decimal(taker_fee, "Комиссия") if Decimal(str(taker_fee)) != 0 else Decimal(0)
    if fee < 0 or fee >= 1:
        raise ValueError("Некорректная ставка комиссии taker")

    if side == "BUY":
        # BASE quantity is calculated and rounded once by normalize_order_request.
        quote_cost = base_amount * price * (Decimal(1) + fee)
        if quote_cost > available_quote:
            raise ValueError(f"Недостаточно доступного баланса {quote}")
    else:
        if base_amount > available_base:
            raise ValueError(f"Недостаточно доступного баланса {base}")

    minimum = MIN_BASE_AMOUNT[base]
    if base_amount < minimum:
        raise ValueError(
            f"Минимальный размер ордера для {pair}: {format(minimum, 'f')} {base}"
        )

    return {
        "amount": _format_amount(base_amount),
        "currencyPair": pair,
        "orderType": "buyLimitOrder" if side == "BUY" else "sellLimitOrder",
        "price": format(price, "f"),
    }


def calculate_buy_quote_budget(available_quote, price, taker_fee=DEFAULT_TAKER_FEE):
    """Return the maximum base quantity purchasable with the available quote balance."""
    quote = _decimal(available_quote, "Доступный баланс")
    price_value = _decimal(price, "Цена")
    fee = Decimal(str(taker_fee))
    if not fee.is_finite() or fee < 0 or fee >= 1:
        raise ValueError("Некорректная ставка комиссии taker")
    return quote / (price_value * (Decimal(1) + fee))
