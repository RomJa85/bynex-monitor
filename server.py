import json
import math
import re
import os
import csv
import io
import sqlite3
import tempfile
import threading
import queue
import time
import uuid
from diagnostic_events import DiagnosticEventStore
from diagnostic_journal import DiagnosticJournal
from balance_history import BalanceHistory
from arbitrage_execution import ArbitrageExecutionStore
from order_placement import normalize_order_request, DEFAULT_TAKER_FEE, pair_rules
from orderbook_cache import OrderBookCache
from bridge_command_channel import (
    BridgeCommandStore, BridgeTicketStore, PROTOCOL_VERSION,
    encode_websocket_text, encode_websocket_control, receive_websocket_message,
    websocket_accept_value,
)
from admin_settings import (
    DEFAULT_SETTINGS,
    load_settings,
    save_settings,
    resolve_extension_origin,
)
from collections import defaultdict, deque
from contextlib import closing
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP, ROUND_HALF_UP
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, parse_qs
from urllib.request import Request, urlopen

API_BASE = "https://bynex.io/trading/ru/api/symbolOrderBook/pair/"
GITHUB_ORIGIN = "https://romja85.github.io"
BYNEX_ORIGIN = "https://bynex.io"
# Set from the validated administrative configuration during server startup.
# Never accept arbitrary chrome-extension:// origins.
EXTENSION_ORIGIN = DEFAULT_SETTINGS["server"]["extension_origin"]
WALLET_API_PATHS = (
    "/api/wallet-balance",
    "/api/wallet-assets",
    "/api/wallet-extended",
    "/api/external-transfers",
    "/api/bynex-connection",
    "/api/orders/snapshot",
    "/api/orders/transactions",
    "/api/orders/history",
    "/api/arbitrage/active-order",
    "/api/arbitrage/poll-diagnostics",
)


def wallet_origin_allowed(origin, path):
    """BYNEX page or the configured extension, only on the six wallet routes."""
    if path not in WALLET_API_PATHS:
        return False
    return origin in (BYNEX_ORIGIN, EXTENSION_ORIGIN)
HOST = "127.0.0.1"
PORT = 8000

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SECRETS_FILE = os.path.join(BASE_DIR, "secrets.json")
CONFIG_FILE = os.path.join(BASE_DIR, "monitor_config.json")
TELEGRAM_NOTIFICATIONS_FILE = os.path.join(BASE_DIR, "telegram_notifications.json")
STATE_FILE = os.path.join(BASE_DIR, "monitor_state.json")
ARBITRAGE_HISTORY_DB = os.path.join(BASE_DIR, "arbitrage_history.db")
BALANCE_HISTORY_DB = os.path.join(BASE_DIR, "balance_history.db")

PAIRS = {
    "USDT-BYN", "USDT-USD",
    "LTC-USDT", "LTC-BYN", "LTC-USD",
    "BTC-USDT", "BTC-BYN", "BTC-USD",
    "SOL-USDT", "SOL-BYN", "SOL-USD",
    "ETH-USDT", "ETH-BYN", "ETH-USD",
}

SUPPORTED_STARTING_CURRENCIES = {"USD", "USDT", "BYN"}
WALLET_ASSETS_MAX_AGE_SECONDS = 180

DEFAULT_CONFIG = {
    "revision": 0,
    "auto_enabled": False,
    "interval": 2,
    "orders_closed_limit": 50,
    "cards": [
        {
            "id": "1",
            "pair": "USDT-BYN",
            "bid": {"value": "", "mode": "order"},
            "ask": {"value": "", "mode": "order"},
        }
    ],
    "arbitrage": {
        "enabled": False,
        "currency": "USDT",
        "amount": 100,
        "fee": 0.1,
        "min_margin": 0.3,
    },
}

lock = threading.RLock()
# Сериализует атомарные записи разных JSON-файлов.
atomic_write_lock = threading.Lock()
# Сериализует получение snapshot и запись состояния ордеров.
orders_state_persist_lock = threading.Lock()
config = None
admin_settings = None
DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS = {
    "price_control": True,
    "arbitrage": True,
    "order_closed": True,
    "order_progress": True,
    "balance_snapshot": True,
    "balance_warning": True,
}
telegram_notification_settings = dict(DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS)
fired_state = {}
status_state = {}
wallet_balance_state = {
    "currency": None,
    "balance": None,
    "received_at": None,
}
wallet_assets_state = {
    "assets": [],
    "received_at": None,
}
orders_state = {
    "initialized": False,
    "open": {},
    "pending": {},
    "closed": [],
    "history_records": {},
    "progress_notifications": [],
    "updated_at": None,
}
orders_notification_inflight = set()
ORDERS_STATE_FILE = os.path.join(BASE_DIR, "orders_state.json")
bynex_connection_state = {
    "page_present": False,
    "auth_state": "unknown",
    "api_status": None,
    "last_seen_at": None,
    "last_api_check_at": None,
    "last_api_success_at": None,
}
monitor_thread = None
balance_history = None
stop_event = threading.Event()
wake_event = threading.Event()
# Ограничиваем суммарное число одновременных обращений к BYNEX
# независимо от количества вкладок и фоновых/браузерных запросов.
orderbook_upstream_semaphore = threading.BoundedSemaphore(3)
orderbook_cache = OrderBookCache()
arbitrage_execution_lock = threading.RLock()
arbitrage_execution_wake_event = threading.Event()
arbitrage_execution_thread = None
diagnostic_journal = DiagnosticJournal(os.path.join(BASE_DIR, "diagnostics"))
diagnostic_event_store = DiagnosticEventStore(journal=diagnostic_journal)
bridge_command_store = None
arbitrage_execution_store = None
bridge_ticket_store = BridgeTicketStore()
bridge_config_updates = queue.Queue(maxsize=1)
bridge_connection_state = {
    "status": "disconnected",
    "bridge_id": None,
    "connected_at": None,
    "last_contact_at": None,
    "last_error": None,
}


# Ограниченная история замеров: не пишется на диск и не растёт бесконечно.
DIAGNOSTICS_ROLLING = 300
timing_samples = defaultdict(lambda: deque(maxlen=DIAGNOSTICS_ROLLING))

# HTTP request diagnostics are kept in memory and exposed through /api/status.
# Route cardinality is bounded so arbitrary URL paths cannot grow this map forever.
HTTP_DIAGNOSTICS_MAX_ROUTES = 100
http_metrics = {
    "active_handlers": 0,
    "peak_active_handlers": 0,
    "requests_total": 0,
    "errors_4xx": 0,
    "errors_5xx": 0,
    "no_response": 0,
    "status_codes": {},
    "routes": {},
    "last_request_at": None,
}


def record_http_request(route, duration, status):
    route = route if route.startswith("/api/") else "static/other"
    now = utc_now()
    with lock:
        http_metrics["requests_total"] += 1
        http_metrics["last_request_at"] = now
        if status is None:
            http_metrics["no_response"] += 1
        else:
            code = str(int(status))
            codes = http_metrics["status_codes"]
            codes[code] = codes.get(code, 0) + 1
            if 400 <= int(status) < 500:
                http_metrics["errors_4xx"] += 1
            elif 500 <= int(status) < 600:
                http_metrics["errors_5xx"] += 1

        routes = http_metrics["routes"]
        if (
            route != "other"
            and route not in routes
            and len(routes) >= HTTP_DIAGNOSTICS_MAX_ROUTES - 1
        ):
            route = "other"
        routes[route] = routes.get(route, 0) + 1
        timing_samples["http_request_total:" + route].append(
            max(0.0, float(duration))
        )


def http_metrics_snapshot():
    with lock:
        return {
            **http_metrics,
            "status_codes": dict(http_metrics["status_codes"]),
            "routes": dict(http_metrics["routes"]),
        }


def record_timing(name, duration, pair=None):
    key = name if pair is None else "{}:{}".format(name, pair)
    with lock:
        timing_samples[key].append(max(0.0, float(duration)))


def summarize_timings():
    result = {}
    with lock:
        snapshot = {key: list(values) for key, values in timing_samples.items()}
    for key, values in snapshot.items():
        ordered = sorted(values)
        count = len(ordered)
        result[key] = {
            "count": count,
            "min": round(ordered[0], 4),
            "mean": round(sum(ordered) / count, 4),
            "p50": round(ordered[max(0, math.ceil(count * 0.50) - 1)], 4),
            "p95": round(ordered[max(0, math.ceil(count * 0.95) - 1)], 4),
            "max": round(ordered[-1], 4),
            "over_1s": sum(value > 1 for value in values),
            "over_2s": sum(value > 2 for value in values),
            "over_3s": sum(value > 3 for value in values),
        }
    return result


# Диагностика фонового мониторинга. Счётчики действуют с момента запуска сервера.
monitor_metrics = {
    "thread_started": False,
    "last_cycle_started_at": None,
    "last_cycle_completed_at": None,
    "last_success_at": None,
    "last_error_at": None,
    "last_error": None,
    "last_pair": None,
    "orderbook_pairs": {},
    "cycles": 0,
    "successful_requests": 0,
    "failed_requests": 0,
    "last_cycle_duration_seconds": None,
    "active_pairs": 0,
    "active_controllers": 0,
    "telegram_sent": 0,
    "telegram_failed": 0,
    "arbitrage_signals": 0,
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_telegram_notification_settings(value):
    if not isinstance(value, dict):
        raise ValueError("Ожидался объект настроек Telegram")
    settings = dict(DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS)
    for key, enabled in value.items():
        if key not in settings:
            raise ValueError("Неизвестный тип Telegram-уведомления: " + str(key))
        if not isinstance(enabled, bool):
            raise ValueError("Настройка Telegram должна быть логическим значением: " + key)
        settings[key] = enabled
    return settings


def load_telegram_notification_settings():
    if not os.path.exists(TELEGRAM_NOTIFICATIONS_FILE):
        settings = dict(DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS)
        atomic_write_json(TELEGRAM_NOTIFICATIONS_FILE, settings)
        return settings
    try:
        with open(TELEGRAM_NOTIFICATIONS_FILE, "r", encoding="utf-8") as file:
            return validate_telegram_notification_settings(json.load(file))
    except (OSError, json.JSONDecodeError, ValueError) as error:
        print("WARNING: настройки Telegram не прочитаны ({}). Используются значения по умолчанию.".format(type(error).__name__))
        return dict(DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS)


def telegram_notification_enabled(kind):
    with lock:
        return bool(telegram_notification_settings.get(
            kind, DEFAULT_TELEGRAM_NOTIFICATION_SETTINGS.get(kind, True)
        ))


def balance_history_notification_enabled(kind):
    setting_key = {
        "snapshot": "balance_snapshot",
        "warning": "balance_warning",
    }.get(kind)
    return True if setting_key is None else telegram_notification_enabled(setting_key)


def get_server_settings():
    try:
        settings, _ = load_settings()
        return settings.get("server", DEFAULT_SETTINGS["server"])
    except (ValueError, OSError):
        return DEFAULT_SETTINGS["server"]


def get_arbitrage_archive_settings():
    try:
        settings, _ = load_settings()
        return settings.get("arbitrage_archive", DEFAULT_SETTINGS["arbitrage_archive"])
    except (ValueError, OSError):
        return DEFAULT_SETTINGS["arbitrage_archive"]


def get_history_connection():
    timeout = get_arbitrage_archive_settings()["sqlite_timeout_seconds"]
    connection = sqlite3.connect(ARBITRAGE_HISTORY_DB, timeout=timeout)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = {}".format(timeout * 1000))
    return connection


def init_arbitrage_history_db():
    with closing(get_history_connection()) as connection:
        connection.execute("PRAGMA journal_mode = WAL")
        connection.execute("""
            CREATE TABLE IF NOT EXISTS arbitrage_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                calculated_at TEXT NOT NULL,
                start_currency TEXT NOT NULL,
                start_amount REAL NOT NULL,
                final_amount REAL NOT NULL,
                profit REAL NOT NULL,
                margin REAL NOT NULL,
                min_margin REAL NOT NULL,
                meets_threshold INTEGER NOT NULL,
                total_fees_json TEXT NOT NULL,
                route_json TEXT NOT NULL,
                config_revision INTEGER NOT NULL
            )
        """)
        connection.execute("CREATE INDEX IF NOT EXISTS idx_arb_history_date ON arbitrage_history(calculated_at DESC, id DESC)")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_arb_history_currency ON arbitrage_history(start_currency)")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_arb_history_margin ON arbitrage_history(margin)")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_arb_history_threshold ON arbitrage_history(meets_threshold)")
        archive_settings = get_arbitrage_archive_settings()
        if archive_settings["auto_cleanup"] and archive_settings["retention_days"] > 0:
            connection.execute(
                "DELETE FROM arbitrage_history WHERE datetime(calculated_at) < datetime('now', ?)",
                ("-{} days".format(archive_settings["retention_days"]),),
            )
        connection.commit()


def aggregate_route_fees(route):
    totals = {}
    for step in route.get("steps", []):
        currency = step.get("fee_currency")
        amount = float(step.get("fee_amount", 0))
        if currency and amount:
            totals[currency] = totals.get(currency, 0.0) + amount
    return totals


def save_arbitrage_routes(routes, min_margin, config_revision):
    if not get_arbitrage_archive_settings()["enabled"]:
        return 0
    if not routes:
        return 0
    archive_settings = get_arbitrage_archive_settings()
    timestamp = utc_now()
    rows = []
    for route in routes:
        fees = aggregate_route_fees(route)
        route_data = dict(route)
        route_data["calculated_at"] = timestamp
        route_data["min_margin"] = float(min_margin)
        route_data["meets_threshold"] = bool(route["margin"] >= min_margin)
        rows.append((
            timestamp,
            route["currency"],
            float(route["amount"]),
            float(route["final"]),
            float(route["profit"]),
            float(route["margin"]),
            float(min_margin),
            1 if route["margin"] >= min_margin else 0,
            json.dumps(fees, ensure_ascii=False, separators=(",", ":")),
            json.dumps(route_data, ensure_ascii=False, separators=(",", ":")),
            int(config_revision),
        ))
    with closing(get_history_connection()) as connection:
        if archive_settings["auto_cleanup"] and archive_settings["retention_days"] > 0:
            connection.execute(
                "DELETE FROM arbitrage_history WHERE datetime(calculated_at) < datetime('now', ?)",
                ("-{} days".format(archive_settings["retention_days"]),),
            )
        connection.executemany("""
            INSERT INTO arbitrage_history (
                calculated_at, start_currency, start_amount, final_amount,
                profit, margin, min_margin, meets_threshold,
                total_fees_json, route_json, config_revision
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)
        connection.commit()
    return len(rows)


def history_filter_sql(params):
    clauses = []
    values = []
    date_from = params.get("date_from", [None])[0]
    date_to = params.get("date_to", [None])[0]
    currency = params.get("start_currency", [None])[0]
    min_margin = params.get("min_margin", [None])[0]
    criterion = params.get("criterion", ["all"])[0]

    if date_from:
        clauses.append("calculated_at >= ?")
        values.append(date_from + "T00:00:00")
    if date_to:
        try:
            next_day = datetime.strptime(date_to, "%Y-%m-%d") + timedelta(days=1)
        except ValueError:
            raise ValueError("Некорректная конечная дата фильтра")
        clauses.append("calculated_at < ?")
        values.append(next_day.strftime("%Y-%m-%d") + "T00:00:00")
    if currency and currency != "all":
        clauses.append("start_currency = ?")
        values.append(currency.upper())
    if min_margin not in (None, ""):
        try:
            threshold = float(min_margin)
            if not math.isfinite(threshold):
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError("Некорректное значение минимальной доходности")
        clauses.append("margin >= ?")
        values.append(threshold)
    if criterion == "yes":
        clauses.append("meets_threshold = 1")
    elif criterion == "no":
        clauses.append("meets_threshold = 0")
    elif criterion != "all":
        raise ValueError("Некорректный фильтр соответствия порогу")
    return (" WHERE " + " AND ".join(clauses) if clauses else ""), values


def history_row_to_dict(row):
    item = dict(row)
    item["meets_threshold"] = bool(item["meets_threshold"])
    if "is_current" in item:
        item["is_current"] = bool(item["is_current"])
    item["total_fees"] = json.loads(item.pop("total_fees_json") or "{}")
    item.pop("route_json", None)
    return item


def get_arbitrage_history(params):
    where_sql, values = history_filter_sql(params)
    try:
        page = max(1, int(params.get("page", ["1"])[0]))
        page_size = int(params.get("page_size", ["25"])[0])
    except (TypeError, ValueError):
        raise ValueError("Некорректные параметры пагинации")
    if page_size not in (10, 25, 50, 100, 250):
        raise ValueError("Недопустимый размер страницы")
    with closing(get_history_connection()) as connection:
        total = connection.execute(
            "SELECT COUNT(*) FROM arbitrage_history" + where_sql, values
        ).fetchone()[0]
        rows = connection.execute(
            "SELECT id, calculated_at, start_currency, start_amount, final_amount, "
            "profit, margin, min_margin, meets_threshold, total_fees_json, "
            "calculated_at = (SELECT MAX(calculated_at) FROM arbitrage_history) AS is_current "
            "FROM arbitrage_history" + where_sql +
            " ORDER BY calculated_at DESC, id DESC LIMIT ? OFFSET ?",
            values + [page_size, (page - 1) * page_size],
        ).fetchall()
    return {
        "items": [history_row_to_dict(row) for row in rows],
        "page": page,
        "page_size": page_size,
        "total": total,
        "pages": (total + page_size - 1) // page_size,
    }


def get_arbitrage_history_detail(record_id):
    with closing(get_history_connection()) as connection:
        row = connection.execute(
            "SELECT id, calculated_at, start_currency, start_amount, final_amount, "
            "profit, margin, min_margin, meets_threshold, total_fees_json, route_json, "
            "calculated_at = (SELECT MAX(calculated_at) FROM arbitrage_history) AS is_current "
            "FROM arbitrage_history WHERE id = ?",
            (record_id,),
        ).fetchone()
    if row is None:
        return None
    item = history_row_to_dict(row)
    item["route"] = json.loads(row["route_json"])
    return item


def export_arbitrage_history(params):
    export_format = params.get("format", ["csv"])[0].lower()
    scope = params.get("scope", ["filtered"])[0].lower()
    if export_format not in ("csv", "json") or scope not in ("all", "filtered"):
        raise ValueError("Некорректные параметры экспорта")
    if scope == "all":
        where_sql, values = "", []
    else:
        where_sql, values = history_filter_sql(params)
    with closing(get_history_connection()) as connection:
        rows = connection.execute(
            "SELECT id, calculated_at, start_currency, start_amount, final_amount, "
            "profit, margin, min_margin, meets_threshold, total_fees_json, route_json "
            "FROM arbitrage_history" + where_sql +
            " ORDER BY calculated_at DESC, id DESC",
            values,
        ).fetchall()
    records = []
    for row in rows:
        item = history_row_to_dict(row)
        item["route"] = json.loads(row["route_json"])
        records.append(item)
    if export_format == "json":
        return "application/json; charset=utf-8", json.dumps(records, ensure_ascii=False, indent=2)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "id", "calculated_at", "start_currency", "start_amount",
        "final_amount", "profit", "margin_percent", "min_margin_percent",
        "meets_threshold", "total_fees", "route_details"
    ])
    for item in records:
        writer.writerow([
            item["id"], item["calculated_at"], item["start_currency"],
            item["start_amount"], item["final_amount"], item["profit"],
            item["margin"], item["min_margin"], item["meets_threshold"],
            json.dumps(item["total_fees"], ensure_ascii=False),
            json.dumps(item["route"], ensure_ascii=False),
        ])
    return "text/csv; charset=utf-8", output.getvalue()


def update_metrics(**values):
    with lock:
        monitor_metrics.update(values)


def record_orderbook_result(pair, success, error=None):
    now = utc_now()
    with lock:
        monitor_metrics["last_pair"] = pair
        pair_state = monitor_metrics["orderbook_pairs"].setdefault(pair, {
            "status": "unknown",
            "last_success_at": None,
            "last_error_at": None,
            "last_error": None,
            "consecutive_failures": 0,
        })
        if success:
            monitor_metrics["successful_requests"] += 1
            monitor_metrics["last_success_at"] = now
            pair_state.update({
                "status": "ok",
                "last_success_at": now,
                "consecutive_failures": 0,
            })
        else:
            monitor_metrics["failed_requests"] += 1
            monitor_metrics["last_error_at"] = now
            monitor_metrics["last_error"] = "{}: {}".format(pair, str(error)[:300])
            pair_state.update({
                "status": "error",
                "last_error_at": now,
                "last_error": str(error)[:300],
                "consecutive_failures": pair_state["consecutive_failures"] + 1,
            })



def record_backend_orderbook_diagnostic(pair, error, duration_seconds):
    """Record one safe diagnostic event for a failed background order-book fetch."""
    if isinstance(error, json.JSONDecodeError):
        stage = "upstream_json_parse"
        error_type = "invalid_json"
        message = "Background monitor received invalid JSON"
    elif isinstance(error, HTTPError):
        stage = "upstream_http"
        error_type = "http_error"
        message = "Background monitor received an upstream HTTP error"
    elif isinstance(error, TimeoutError):
        stage = "upstream_http"
        error_type = "timeout"
        message = "Background monitor upstream request timed out"
    elif isinstance(error, URLError):
        stage = "upstream_http"
        if isinstance(error.reason, TimeoutError):
            error_type = "timeout"
            message = "Background monitor upstream request timed out"
        else:
            error_type = "network"
            message = "Background monitor upstream network error"
    elif isinstance(error, ValueError) and str(error) == "Стакан пуст":
        stage = "empty_orderbook"
        error_type = "empty_orderbook"
        message = "Background monitor received an empty order book"
    elif isinstance(error, OSError):
        stage = "upstream_http"
        error_type = "network"
        message = "Background monitor upstream connection error"
    else:
        stage = "upstream_http"
        error_type = "upstream_error"
        message = "Background monitor order-book processing failed"

    diagnostic_event_store.add_event_result({
        "source": "backend",
        "pair": pair,
        "stage": stage,
        "duration_ms": max(0, round(duration_seconds * 1000)),
        "attempt": 1,
        "max_attempts": 1,
        "error_type": error_type,
        "message": message,
    })




def decimal_value(value, default="0"):
    try:
        result = Decimal(str(value if value is not None else default))
        return result if result.is_finite() else Decimal(default)
    except (InvalidOperation, ValueError, TypeError):
        return Decimal(default)


def progress_notification_text(order):
    return (
        "Изменение исполнения ордера BYNEX\n"
        "Пара: {}\n"
        "Тип: {}\n"
        "Цена: {}\n"
        "Объём: {}\n"
        "Исполнено: {} ({}%)\n"
        "Остаток: {}"
    ).format(
        order.get("pair", "—"), order.get("side", "—"), order.get("price", "—"),
        order.get("amount", "—"), order.get("executed_amount", "0"),
        order.get("execution_percent", "0"), order.get("rest", "—")
    )


def format_order_volume(value):
    if value is None or value == "":
        return "—"
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return str(value)
    if not number.is_finite():
        return str(value)
    formatted = format(number, "f")
    if number == number.to_integral_value():
        return formatted.split(".", 1)[0] + ".00"
    if "." in formatted:
        formatted = formatted.rstrip("0").rstrip(".")
    return formatted


def format_order_closed_at(value):
    if not value:
        return "—"
    try:
        timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return timestamp.astimezone().strftime("%d-%m-%Y %H:%M")
    except (TypeError, ValueError):
        return str(value)


def order_notification_text(order):
    pair = order.get("pair", "—")
    side = order.get("side", "Ордер")
    status = order.get("final_status", "закрыт")
    return (
        "Ордер BYNEX закрыт\n"
        "Пара: {}\n"
        "Тип: {}\n"
        "Цена: {}\n"
        "Объём: {}\n"
        "Исполнено: {} ({}%)\n"
        "Статус: {}\n"
        "Закрыт: {}"
    ).format(
        pair, side, order.get("price", "—"),
        format_order_volume(order.get("amount")),
        format_order_volume(order.get("executed_amount", "0")),
        order.get("execution_percent", "0"), status,
        format_order_closed_at(order.get("closed_at"))
    )

def order_exchange_name(order):
    """Return the canonical exchange identifier; legacy records belong to BYNEX."""
    value = str(order.get("exchange_name") or "Bynex").strip()
    if value != "Bynex":
        raise ValueError("Неподдерживаемая биржа: " + value)
    return value


def order_storage_key(exchange_name, order_id):
    return "{}:{}".format(exchange_name, str(order_id))


def order_history_key(exchange_name, category, record):
    order = record.get("order") if isinstance(record.get("order"), dict) else {}
    order_id = str(order.get("id") or "").strip()
    guid = str(record.get("guid") or "").strip()
    if guid:
        identity = "guid:" + guid
    else:
        identity = "close:" + str(record.get("closeDate") or "")
    return "{}:{}:{}:{}".format(exchange_name, order_id, category, identity)


def persist_orders_state():
    # Snapshot и запись выполняются последовательно: более старый snapshot
    # не сможет завершить запись после более нового.
    with orders_state_persist_lock:
        with lock:
            snapshot = json.loads(json.dumps(orders_state))
        atomic_write_json(ORDERS_STATE_FILE, snapshot)


def discard_disabled_order_notifications():
    changed = False
    with lock:
        if not telegram_notification_enabled("order_closed"):
            for item in orders_state["closed"]:
                if not item.get("notification_sent"):
                    item["notification_sent"] = True
                    changed = True
        if not telegram_notification_enabled("order_progress"):
            for event in orders_state["progress_notifications"]:
                if not event.get("notification_sent"):
                    event["notification_sent"] = True
                    changed = True
    if changed:
        persist_orders_state()


def retry_order_notifications():
    skipped_cancellation_notifications = False
    skipped_disabled_notifications = False
    with lock:
        pending_notifications = []
        for item in orders_state["closed"]:
            if item.get("notification_sent"):
                continue
            # Пользователь отменяет ордера вручную: Telegram не отправляем
            # для отмены ни без исполнения, ни после частичного исполнения.
            is_cancellation = (
                item.get("history_category") == "canceled"
                or "остаток отменён" in str(item.get("final_status", "")).lower()
                or str(item.get("final_status", "")).lower() == "отменён без исполнения"
            )
            if is_cancellation or decimal_value(item.get("executed_amount", "0")) <= 0:
                item["notification_sent"] = True
                skipped_cancellation_notifications = True
                continue
            if not telegram_notification_enabled("order_closed"):
                item["notification_sent"] = True
                skipped_disabled_notifications = True
                continue
            order_id = str(item.get("id", ""))
            if order_id not in orders_notification_inflight:
                orders_notification_inflight.add(order_id)
                pending_notifications.append(dict(item))
    with lock:
        progress_events = []
        for event in orders_state["progress_notifications"]:
            event_key = "progress:" + str(event.get("event_id", ""))
            if event.get("notification_sent"):
                continue
            if not telegram_notification_enabled("order_progress"):
                event["notification_sent"] = True
                skipped_disabled_notifications = True
                continue
            if event_key not in orders_notification_inflight:
                orders_notification_inflight.add(event_key)
                progress_events.append(dict(event))
    if skipped_cancellation_notifications or skipped_disabled_notifications:
        persist_orders_state()
    for item in pending_notifications:
        order_id = str(item.get("id", ""))
        sent = False
        try:
            if telegram_notification_enabled("order_closed"):
                sent = send_telegram_message(order_notification_text(item))
            else:
                sent = True
        finally:
            with lock:
                orders_notification_inflight.discard(order_id)
                if sent:
                    for stored in orders_state["closed"]:
                        if stored.get("id") == order_id:
                            stored["notification_sent"] = True
                            break
            if sent:
                persist_orders_state()

    for event in progress_events:
        event_key = "progress:" + str(event.get("event_id", ""))
        sent = False
        try:
            if telegram_notification_enabled("order_progress"):
                sent = send_telegram_message(progress_notification_text(event))
            else:
                sent = True
        finally:
            with lock:
                orders_notification_inflight.discard(event_key)
                if sent:
                    for stored in orders_state["progress_notifications"]:
                        if stored.get("event_id") == event.get("event_id"):
                            stored["notification_sent"] = True
                            break
            if sent:
                persist_orders_state()


def get_active_arbitrage_order_polling_state():
    """Expose the durable active order to Bridge; never mutate execution state here."""
    poll_interval_ms = 500
    timeout_seconds = 5
    if isinstance(admin_settings, dict):
        server_settings = admin_settings.get("server", {})
        poll_interval_ms = server_settings.get(
            "arbitrage_transaction_poll_interval_ms", poll_interval_ms
        )
        timeout_seconds = server_settings.get(
            "arbitrage_no_transaction_timeout_seconds", timeout_seconds
        )
    try:
        poll_interval_ms = int(poll_interval_ms)
    except (TypeError, ValueError):
        poll_interval_ms = 500
    poll_interval_ms = min(5000, max(100, poll_interval_ms))
    try:
        timeout_seconds = float(timeout_seconds)
    except (TypeError, ValueError):
        timeout_seconds = 5
    if not math.isfinite(timeout_seconds):
        timeout_seconds = 5
    timeout_seconds = min(300, max(1, timeout_seconds))

    execution = (
        arbitrage_execution_store.get_active_execution()
        if arbitrage_execution_store is not None else None
    )
    if not execution:
        return {"active": False, "poll_interval_ms": 2000}
    try:
        leg_index = int(execution.get("current_leg", 0))
    except (TypeError, ValueError):
        return {"active": False, "poll_interval_ms": 2000}
    legs = execution.get("legs")
    if not isinstance(legs, list):
        return {"active": False, "poll_interval_ms": 2000}
    leg = next(
        (item for item in legs if isinstance(item, dict)
         and int(item.get("leg_index", -1)) == leg_index),
        None,
    )
    order_id = str((leg or {}).get("order_id") or "").strip()
    if not order_id:
        return {"active": False, "poll_interval_ms": 2000}

    cancel_requested = (
        leg.get("state") == "cancel_requested"
        or execution.get("state") == "cancelling_remainder"
        or execution.get("stop_reason") == "user_cancel_requested"
    )
    cancel_operation = None
    if cancel_requested and bridge_command_store is not None:
        cancel_operation = bridge_command_store.get_order_close_operation(
            "Bynex", order_id
        )
    fill_progress = arbitrage_execution_store.get_leg_fill_progress(
        execution.get("execution_id"), leg_index
    )
    history_from_ms = None
    try:
        created_at = datetime.fromisoformat(
            str(execution.get("created_at") or "").replace("Z", "+00:00")
        )
        history_from_ms = max(0, int(created_at.timestamp() * 1000))
    except (TypeError, ValueError, OverflowError):
        pass
    leg_facts = leg.get("facts") if isinstance(leg.get("facts"), dict) else {}
    poll_diagnostics = leg_facts.get("arbitrage_poll_diagnostics")
    poll_diagnostics = poll_diagnostics if isinstance(poll_diagnostics, dict) else {}
    history_checked_at = poll_diagnostics.get("history_checked_at")
    history_confirmation = leg_facts.get("order_history_confirmation")
    # The first targeted history lookup is required as soon as the placement
    # response has supplied an order ID. A fast fill may already be absent
    # from the open-order list, so do not wait for the inactivity timeout.
    history_check_required = not bool(history_checked_at)
    activity_reference_at = fill_progress.get("activity_reference_at")
    if activity_reference_at and history_checked_at:
        try:
            activity_time = datetime.fromisoformat(
                str(activity_reference_at).replace("Z", "+00:00")
            )
            elapsed = (datetime.now(timezone.utc) - activity_time).total_seconds()
            checked_time = datetime.fromisoformat(
                str(history_checked_at).replace("Z", "+00:00")
            )
            history_check_required = (
                elapsed >= timeout_seconds and checked_time < activity_time
            )
        except (TypeError, ValueError, OverflowError):
            history_check_required = True
    # An open-order-list miss only proves that the order disappeared from the
    # open list. While cancellation is pending, keep querying exact-ID history
    # until BYNEX supplies an authoritative terminal category.
    awaiting_terminal_history = (
        execution.get("state") == "cancelling_remainder"
        or leg.get("state") in ("cancel_requested", "cancelled")
        or execution.get("stop_reason") == "user_cancel_requested"
    )
    if awaiting_terminal_history and not isinstance(history_confirmation, dict):
        history_check_required = True
    return {
        "active": True,
        "execution_id": execution.get("execution_id"),
        "leg_index": leg_index,
        "order_id": order_id,
        "chain_started_at": execution.get("created_at"),
        "history_from_ms": history_from_ms,
        "history_check_required": history_check_required,
        "pair": leg.get("pair"),
        "side": leg.get("side"),
        "requested_amount": fill_progress.get("requested_amount"),
        "filled_amount": fill_progress.get("filled_amount"),
        "remaining_amount": fill_progress.get("remaining_amount"),
        "fill_percent": (
            str((Decimal(fill_progress["filled_amount"]) /
                 Decimal(fill_progress["requested_amount"]) * Decimal("100")).quantize(Decimal("0.01")))
            if Decimal(fill_progress["requested_amount"]) > 0 else "0"
        ),
        "leg_state": leg.get("state"),
        "execution_state": execution.get("state"),
        "poll_interval_ms": poll_interval_ms,
        "no_transaction_timeout_seconds": timeout_seconds,
        "cancel_requested": cancel_requested,
        "cancel_operation": cancel_operation,
    }

def _process_order_transactions_unlocked(order_id, transactions, open_order_absent=False):
    """Store transaction diagnostics and confirm command cancellations via fresh open-list + empty transactions."""
    order_id = str(order_id)
    if not isinstance(transactions, list):
        raise ValueError("Ожидался список транзакций")
    for item in transactions:
        if not isinstance(item, dict) or item.get("amount") is None:
            raise ValueError("В транзакции отсутствует сумма исполнения")
        try:
            transaction_amount = Decimal(str(item["amount"]))
        except (InvalidOperation, ValueError, TypeError):
            raise ValueError("Некорректная сумма исполнения в транзакции")
        if not transaction_amount.is_finite() or transaction_amount <= 0:
            raise ValueError("Сумма исполнения в транзакции должна быть положительной")

    storage_key = order_storage_key("Bynex", order_id)
    execution_leg = (
        arbitrage_execution_store.find_leg_by_order_id(order_id)
        if arbitrage_execution_store is not None else None
    )
    close_confirmed = False
    with lock:
        pending = orders_state["pending"].get(storage_key)
        operation = (
            bridge_command_store.get_order_close_operation("Bynex", order_id)
            if bridge_command_store is not None else None
        )
        if pending is None and operation is None and execution_leg is None:
            return None
        if pending is not None:
            pending["transaction_count"] = len(transactions)
            pending["transactions_checked_at"] = utc_now()
            result = dict(pending)
        else:
            # Execution polling must be acknowledged even when the order is
            # still open and therefore is not in the ordinary cancellation queue.
            result = {"id": order_id, "exchange_name": "Bynex"}
        # The empty transaction response is meaningful only after the Bridge
        # has independently fetched a fresh BYNEX open-order list and verified
        # that this exact order is absent. Non-empty transactions are left to
        # the normal history reconciliation because they may represent fills.
        if (open_order_absent and operation is not None
                and (not transactions or operation.get("source") == "arbitrage" or execution_leg is not None)):
            operation_state = operation.get("state")
            if operation_state == "confirmed":
                close_confirmed = True
            elif (
                operation_state in ("queued", "running", "awaiting_verification", "uncertain")
                and (
                    not transactions
                    or operation.get("source") == "arbitrage"
                )
            ):
                # For automated remainder cancellation, absence from a fresh
                # BYNEX open-order list confirms closure even when prior fills
                # exist; the accompanying transaction response is retained.
                close_confirmed = bridge_command_store.update_order_close_state(
                    "Bynex", order_id, "confirmed"
                ) is True
        if close_confirmed:
            # Publish the fast result in the same closed-orders collection used
            # by the UI. A later real history record replaces this provisional
            # record with authoritative execution details.
            current = (
                pending
                or orders_state["open"].get(storage_key)
                or {}
            )
            amount = str(current.get("amount", "0"))
            is_arbitrage_cancel = (
                execution_leg is not None
                or (operation is not None and operation.get("source") == "arbitrage")
            )
            if is_arbitrage_cancel and Decimal(amount or "0") <= 0 and execution_leg:
                stored_leg = arbitrage_execution_store.get_leg(
                    execution_leg["execution_id"], execution_leg["leg_index"]
                )
                amount = str((stored_leg or {}).get("requested_amount") or "0")
            executed_amount = Decimal("0")
            if is_arbitrage_cancel:
                executed_amount = sum(
                    (Decimal(str(item["amount"])) for item in transactions),
                    Decimal("0"),
                )
            try:
                order_amount = Decimal(amount)
            except (InvalidOperation, ValueError):
                order_amount = executed_amount
            remaining_amount = max(Decimal("0"), order_amount - executed_amount)
            execution_percent = (
                executed_amount / order_amount * Decimal("100")
                if order_amount > 0 else Decimal("0")
            )
            final_status = (
                "Ожидает подтверждения истории BYNEX"
                if execution_leg is not None
                else "Исполнен полностью"
                if is_arbitrage_cancel and order_amount > 0
                and executed_amount >= order_amount
                else "Частично исполнен, остаток отменён"
                if is_arbitrage_cancel and executed_amount > 0
                else "Отменён без исполнения"
            )
            closed = {
                **current,
                "id": order_id,
                "exchange_name": "Bynex",
                "amount": amount,
                "rest": str(remaining_amount) if is_arbitrage_cancel else amount,
                "executed_amount": str(executed_amount) if is_arbitrage_cancel else "0",
                "remaining_amount": str(remaining_amount) if is_arbitrage_cancel else amount,
                "execution_percent": str(execution_percent) if is_arbitrage_cancel else "0",
                "state": "closed",
                "final_status": final_status,
                "close_confirmation_source": (
                    "fresh_open_order_list_provisional"
                    if execution_leg is not None else "transactions"
                ),
                "closed_at": utc_now(),
                "notification_sent": True,
            }
            orders_state["open"].pop(storage_key, None)
            orders_state["pending"].pop(storage_key, None)
            orders_state["closed"] = [
                item for item in orders_state["closed"]
                if order_storage_key(item.get("exchange_name", "Bynex"), item.get("id")) != storage_key
            ]
            orders_state["closed"].insert(0, closed)
            orders_state["closed"] = orders_state["closed"][:500]
            result = {**closed, "close_confirmed": True}
        else:
            result["close_confirmed"] = False
        if pending is not None or close_confirmed:
            orders_state["updated_at"] = utc_now()
    if pending is not None or close_confirmed:
        persist_orders_state()

    # If this order belongs to a persisted arbitrage execution, retain the
    # exchange-reported transactions independently from the ordinary order
    # history. Missing price/ID facts must pause reconciliation, never be
    # replaced with estimates.
    if arbitrage_execution_store is not None:
        try:
            if execution_leg is not None:
                if any(
                    not isinstance(item, dict)
                    or item.get("price") in (None, "")
                    or item.get("id", item.get("transactionId", item.get("transaction_id"))) in (None, "")
                    for item in transactions
                ):
                    arbitrage_execution_store.set_execution_state(
                        execution_leg["execution_id"],
                        "paused",
                        reason="transaction_facts_incomplete",
                        current_leg=execution_leg["leg_index"],
                    )
                else:
                    recorded_transactions = arbitrage_execution_store.record_transactions(
                        execution_leg["execution_id"],
                        execution_leg["leg_index"],
                        transactions,
                        exchange_name="Bynex",
                    )
                    result["arbitrage_transactions_received"] = recorded_transactions["received"]
                    result["arbitrage_transactions_inserted"] = recorded_transactions["inserted"]
                    arbitrage_execution_store.record_transaction_poll(
                        execution_leg["execution_id"],
                        execution_leg["leg_index"],
                        checked_at=utc_now(),
                    )
                    if close_confirmed:
                        # The fresh open-order list confirms disappearance,
                        # not whether the order filled or was cancelled.
                        # Keep the leg non-terminal until exact-ID BYNEX
                        # closed-order history supplies its final category.
                        current_leg = arbitrage_execution_store.get_leg(
                            execution_leg["execution_id"],
                            execution_leg["leg_index"],
                        )
                        if current_leg and current_leg.get("state") not in (
                            "filled", "partially_filled_cancelled", "failed"
                        ):
                            arbitrage_execution_store.set_leg_state(
                                execution_leg["execution_id"],
                                execution_leg["leg_index"],
                                current_leg["state"],
                                facts={
                                    "open_order_absent_at": utc_now(),
                                    "close_confirmation_source": "fresh_open_order_list_provisional",
                                    "awaiting_order_history_confirmation": True,
                                },
                            )
        except (ValueError, sqlite3.Error) as execution_error:
            print("ARBITRAGE EXECUTION: транзакции не сохранены ({}).".format(
                type(execution_error).__name__
            ))
            try:
                if execution_leg is not None:
                    arbitrage_execution_store.set_execution_state(
                        execution_leg["execution_id"],
                        "paused",
                        reason="transaction_reconciliation_error",
                        current_leg=execution_leg["leg_index"],
                    )
            except Exception:
                pass
    arbitrage_execution_wake_event.set()
    return result


def process_order_transactions(order_id, transactions, open_order_absent=False):
    with arbitrage_execution_lock:
        return _process_order_transactions_unlocked(
            order_id, transactions, open_order_absent
        )


def process_order_history(exchange_name, category, record):
    """Apply an authoritative BYNEX history record idempotently."""
    if exchange_name != "Bynex":
        raise ValueError("Неподдерживаемая биржа")
    if category not in ("canceled", "partlyCompleted", "completed"):
        raise ValueError("Неизвестная категория истории")
    if not isinstance(record, dict) or not isinstance(record.get("order"), dict):
        raise ValueError("Некорректная запись истории BYNEX")

    source = record["order"]
    order_id = str(source.get("id", "")).strip()
    if not order_id or len(order_id) > 80:
        raise ValueError("Некорректный идентификатор ордера")

    try:
        amount = Decimal(str(source.get("amount", "0")))
        executed = Decimal(str(record.get("sum", "0")))
        remaining = Decimal(str(source.get("rest", max(Decimal("0"), amount - executed))))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Некорректные объёмы в записи истории")
    if (not amount.is_finite() or not executed.is_finite() or
            not remaining.is_finite() or amount <= 0 or executed < 0 or
            remaining < 0 or executed > amount):
        raise ValueError("Недопустимые объёмы в записи истории")

    expected_status = {
        "canceled": (
            "Отменён без исполнения" if executed == 0
            else "Частично исполнен, остаток отменён"
        ),
        "partlyCompleted": "Частично исполнен, остаток закрыт",
        "completed": "Исполнен полностью",
    }[category]
    percent_value = source.get("executionPercent")
    try:
        percent = Decimal(str(percent_value)) if percent_value is not None else (
            executed / amount * Decimal("100")
        )
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Некорректный процент исполнения")
    if not percent.is_finite() or percent < 0 or percent > 100:
        raise ValueError("Недопустимый процент исполнения")

    storage_key = order_storage_key(exchange_name, order_id)
    history_key = order_history_key(exchange_name, category, record)
    now = utc_now()
    was_tracked = False

    # Preserve the existing conflict rule: contradictory history categories
    # are diagnostic evidence, not a basis for changing an execution state.
    with lock:
        conflicting_history = any(
            item.get("exchange_name", "Bynex") == exchange_name
            and str(item.get("order_id")) == order_id
            and item.get("category") != category
            for item in orders_state.setdefault("history_records", {}).values()
        )

    # BYNEX closed-order history is authoritative for an arbitrage leg's
    # terminal status. Reconcile before the idempotent history write so a
    # retry can recover an interruption after the exchange record arrived.
    if arbitrage_execution_store is not None and not conflicting_history:
        execution_leg = arbitrage_execution_store.find_leg_by_order_id(order_id)
        active_execution = arbitrage_execution_store.get_active_execution()
        if (
            execution_leg is not None
            and active_execution is not None
            and execution_leg["execution_id"] == active_execution.get("execution_id")
            and int(execution_leg["leg_index"]) == int(active_execution.get("current_leg", 0))
        ):
            if category == "completed" or remaining == 0:
                history_leg_state = "filled"
            elif executed > 0:
                history_leg_state = "partially_filled_cancelled"
            else:
                history_leg_state = "cancelled"
            with arbitrage_execution_lock:
                latest_execution = arbitrage_execution_store.get_active_execution()
                if (
                    latest_execution is not None
                    and latest_execution.get("execution_id") == execution_leg["execution_id"]
                    and int(latest_execution.get("current_leg", 0)) == int(execution_leg["leg_index"])
                ):
                    arbitrage_execution_store.set_leg_state(
                        execution_leg["execution_id"],
                        execution_leg["leg_index"],
                        history_leg_state,
                        facts={
                            "order_history_confirmation": {
                                "category": category,
                                "leg_state": history_leg_state,
                                "amount": format(amount, "f"),
                                "executed_amount": format(executed, "f"),
                                "remaining_amount": format(remaining, "f"),
                                "execution_percent": format(percent, "f"),
                                "confirmed_at": now,
                            },
                        },
                    )
                    if history_leg_state == "cancelled":
                        if latest_execution.get("stop_reason") == "user_cancel_requested":
                            finalize_arbitrage_user_cancelled(
                                execution_leg["execution_id"], execution_leg["leg_index"]
                            )
                        else:
                            arbitrage_execution_store.finalize_execution(
                                execution_leg["execution_id"], False, {},
                                stop_reason="order_cancelled_without_fills",
                            )
                    elif latest_execution.get("stop_reason") == "user_cancel_requested":
                        finalize_arbitrage_user_cancelled(
                            execution_leg["execution_id"], execution_leg["leg_index"]
                        )
                    else:
                        arbitrage_execution_store.set_execution_state(
                            execution_leg["execution_id"],
                            "reconciling",
                            reason="order_history_confirmed",
                            current_leg=execution_leg["leg_index"],
                            details={
                                "order_id": order_id,
                                "history_category": category,
                                "history_leg_state": history_leg_state,
                            },
                        )

    with lock:
        records = orders_state.setdefault("history_records", {})
        if history_key in records:
            existing = next(
                (item for item in orders_state["closed"]
                 if order_storage_key(item.get("exchange_name", "Bynex"), item.get("id")) == storage_key),
                None,
            )
            # Reconcile the durable close operation even when the order-history
            # snapshot was persisted before a previous process interruption.
            if bridge_command_store is not None:
                close_state = "confirmed" if category == "canceled" else "resolved_other"
                bridge_command_store.update_order_close_state(
                    exchange_name, order_id, close_state
                )
            return dict(existing) if existing else None

        conflicting = [
            item for item in records.values()
            if item.get("exchange_name", "Bynex") == exchange_name
            and str(item.get("order_id")) == order_id
            and item.get("category") != category
        ]
        records[history_key] = {
            "exchange_name": exchange_name,
            "order_id": order_id,
            "category": category,
            "guid": record.get("guid"),
            "close_date": record.get("closeDate"),
            "received_at": now,
            "record": record,
        }
        if conflicting:
            # Keep the raw conflicting evidence for diagnostics, but do not
            # replace an already established business result.
            existing = next(
                (item for item in orders_state["closed"]
                 if order_storage_key(item.get("exchange_name", "Bynex"), item.get("id")) == storage_key),
                None,
            )
            if existing:
                existing["history_conflict"] = True
            orders_state["updated_at"] = now
            result = dict(existing) if existing else None
        else:
            was_tracked = (
                storage_key in orders_state["open"]
                or storage_key in orders_state["pending"]
            )
            current = orders_state["open"].get(storage_key) or orders_state["pending"].get(storage_key) or {}
            order_type = str(source.get("orderType", current.get("order_type", "")))
            side = (
                "Покупка" if "buy" in order_type.lower()
                else "Продажа" if "sell" in order_type.lower()
                else current.get("side", "—")
            )
            result = {
                **current,
                "id": order_id,
                "exchange_name": exchange_name,
                "pair": str(source.get("currencyPair", current.get("pair", ""))).upper(),
                "side": side,
                "order_type": order_type,
                "price": str(source.get("price", current.get("price", ""))),
                "amount": format(amount, "f"),
                "rest": format(remaining, "f"),
                "executed_amount": format(executed, "f"),
                "remaining_amount": format(remaining, "f"),
                "execution_percent": format(percent.quantize(Decimal("0.01")), "f"),
                "state": "closed",
                "final_status": expected_status,
                "history_category": category,
                "history_data": record,
                "history_confirmed_at": now,
                "closed_at": record.get("closeDate") or now,
                # Backfilled history for an untracked order is reconciliation, not a new close event.
                "notification_sent": category == "canceled" or not was_tracked,
            }
            orders_state["open"].pop(storage_key, None)
            orders_state["pending"].pop(storage_key, None)
            orders_state["closed"] = [
                item for item in orders_state["closed"]
                if order_storage_key(item.get("exchange_name", "Bynex"), item.get("id")) != storage_key
            ]
            orders_state["closed"].insert(0, result)
            orders_state["closed"] = orders_state["closed"][:500]
            orders_state["updated_at"] = now

    persist_orders_state()
    if bridge_command_store is not None:
        close_state = "confirmed" if category == "canceled" else "resolved_other"
        bridge_command_store.update_order_close_state(
            exchange_name, order_id, close_state
        )
    if category != "canceled" and was_tracked:
        retry_order_notifications()
    arbitrage_execution_wake_event.set()
    return dict(result) if result is not None else None


def accept_open_orders_snapshot(raw_orders):
    incoming = {}
    for item in raw_orders:
        if not isinstance(item, dict):
            continue
        order_id = str(item.get("id", "")).strip()
        pair = str(item.get("currencyPair", item.get("pair", ""))).upper().strip()
        if not order_id or len(order_id) > 80 or not re.fullmatch(r"[A-Z0-9]{2,12}-[A-Z0-9]{2,12}", pair):
            continue
        order_type = str(item.get("orderType", item.get("type", ""))).strip()
        side = "Покупка" if "buy" in order_type.lower() else ("Продажа" if "sell" in order_type.lower() else order_type or "—")
        amount = str(item.get("amount", "0"))
        rest = str(item.get("rest", amount))
        executed = max(Decimal("0"), decimal_value(amount) - decimal_value(rest))
        percent = decimal_value(item.get("executionPercent"))
        if percent == 0 and decimal_value(amount) > 0 and executed > 0:
            percent = executed / decimal_value(amount) * Decimal("100")
        exchange_name = "Bynex"
        storage_key = order_storage_key(exchange_name, order_id)
        incoming[storage_key] = {
            "id": order_id,
            "exchange_name": exchange_name,
            "pair": pair,
            "side": side,
            "order_type": order_type,
            "price": str(item.get("price", "")),
            "amount": amount,
            "rest": rest,
            "executed_amount": format(executed, "f"),
            "execution_percent": format(percent, "f"),
            "create_date": item.get("createDate"),
            "source_status": str(item.get("status", "")),
            "state": "partially_filled_open" if executed > 0 else "open",
        }

    with lock:
        confirmed_keys = {
            order_storage_key(item.get("exchange_name", "Bynex"), item.get("id"))
            for item in orders_state["closed"]
        }
        for key in list(incoming):
            if key in confirmed_keys:
                incoming.pop(key, None)

        if not orders_state["initialized"]:
            for current in incoming.values():
                current["last_progress_signature"] = current["executed_amount"] + "|" + current["rest"]
            orders_state["open"] = incoming
            orders_state["initialized"] = True
        else:
            previous = orders_state["open"]
            for storage_key, old_order in previous.items():
                if storage_key not in incoming:
                    orders_state["pending"].setdefault(storage_key, {
                        **old_order,
                        "state": "pending_verification",
                        "disappeared_at": utc_now(),
                    })
            for storage_key, current in incoming.items():
                # If the order reappears before history confirms closure,
                # clear its temporary pending-verification state.
                orders_state["pending"].pop(storage_key, None)
                if storage_key in previous:
                    previous_state = previous[storage_key]
                    old_executed = decimal_value(previous_state.get("executed_amount"))
                    new_executed = decimal_value(current.get("executed_amount"))
                    signature = current["executed_amount"] + "|" + current["rest"]
                    if new_executed > old_executed and new_executed > 0:
                        event_id = storage_key + ":" + signature
                        if not any(event.get("event_id") == event_id for event in orders_state["progress_notifications"]):
                            orders_state["progress_notifications"].append({
                                **current,
                                "event_id": event_id,
                                "notification_sent": False,
                            })
                    current["last_progress_signature"] = signature
                    if current["execution_percent"] == "0" and previous_state.get("execution_percent") != "0":
                        current["execution_percent"] = previous_state.get("execution_percent")
                        current["executed_amount"] = previous_state.get("executed_amount")
                        current["state"] = "partially_filled_open"
                else:
                    current["last_progress_signature"] = current["executed_amount"] + "|" + current["rest"]
            orders_state["progress_notifications"] = orders_state["progress_notifications"][-500:]
            orders_state["open"] = incoming
        orders_state["updated_at"] = utc_now()
        pending_ids = [item.get("id") for item in orders_state["pending"].values()]
    persist_orders_state()
    arbitrage_execution_wake_event.set()
    return pending_ids

def request_order_close(exchange_name, order_id, source="manual"):
    """Shared server entry point for manual and monitoring-triggered close requests."""
    if exchange_name != "Bynex":
        raise ValueError("Неподдерживаемая биржа")
    order_id = str(order_id).strip()
    if not order_id or len(order_id) > 80 or not order_id.isdigit():
        raise ValueError("Некорректный идентификатор ордера")
    if source not in ("manual", "monitor_event", "arbitrage"):
        raise ValueError("Некорректный источник закрытия")
    if bridge_command_store is None:
        raise RuntimeError("Канал Bridge не инициализирован")

    storage_key = order_storage_key(exchange_name, order_id)
    # Reserve the operation while holding the same state lock used by history
    # reconciliation, so a just-closed order cannot race into the DELETE queue.
    with lock:
        existing = bridge_command_store.get_order_close_operation(
            exchange_name, order_id
        )
        if existing is not None and existing.get("state") not in ("rejected", "retryable"):
            return {"created": False, "operation": existing}

        order = orders_state["open"].get(storage_key)
        # Automated execution already has a confirmed exchange order ID. Its
        # cancel must not depend on the slower UI open-orders snapshot; the
        # Bridge performs its own fresh exchange-side verification.
        if source != "arbitrage":
            if order is None:
                raise ValueError("Ордер отсутствует среди открытых ордеров")
            if order.get("state") not in ("open", "partially_filled_open"):
                raise ValueError("Текущее состояние ордера не допускает отмену")

        return bridge_command_store.enqueue_order_cancel(
            exchange_name, order_id, source
        )


def request_order_placement(pair, side, price, amount, request_id, source="manual"):
    """Shared order-placement entry point for UI and future server triggers."""
    if bridge_command_store is None:
        raise RuntimeError("Канал Bridge не инициализирован")
    normalized = normalize_order_request(pair, side, price, amount, source)
    request_id = str(request_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", request_id):
        raise ValueError("Некорректный идентификатор операции")
    base, quote = normalized["pair"].split("-", 1)
    params = {
        "request_id": request_id,
        "exchange_name": "Bynex",
        "pair": normalized["pair"],
        "side": normalized["side"],
        "price": normalized["price"],
        "base_amount": normalized["base_amount"],
        "amount_currency": quote if normalized["side"] == "BUY" else base,
        "taker_fee": format(DEFAULT_TAKER_FEE, "f"),
        "min_base_amount": pair_rules(normalized["pair"])["min_base_amount"],
        "price_decimals": pair_rules(normalized["pair"])["price_decimals"],
        "source": source,
    }
    command = bridge_command_store.enqueue_order_placement(params)
    return {
        "created": command["status"] == "queued" and command["attempt"] == 1,
        "request_id": request_id,
        "command_id": command["command_id"],
        "status": command["status"],
    }


def request_order_balance(pair, source="manual", request_id=None):
    if bridge_command_store is None:
        raise RuntimeError("Канал Bridge не инициализирован")
    pair = str(pair or "").upper().strip()
    if source not in ("manual", "arbitrage"):
        raise ValueError("Некорректный источник проверки баланса")
    if request_id is not None:
        request_id = str(request_id).strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", request_id):
            raise ValueError("Некорректный идентификатор проверки баланса")
    return bridge_command_store.enqueue_order_balance(
        pair, source=source, request_id=request_id
    )


def get_orders_snapshot():
    with lock:
        open_orders = [dict(item) for item in orders_state["open"].values()]
        closed_orders = [dict(item) for item in orders_state["closed"]]
        pending_orders = [
            {"exchange_name": item.get("exchange_name", "Bynex"), "id": item.get("id")}
            for item in orders_state["pending"].values()
        ]
        pending_ids = [item["id"] for item in pending_orders]
        initialized = orders_state["initialized"]
        updated_at = orders_state["updated_at"]
    if bridge_command_store is not None:
        close_operations = {
            (item["exchange_name"], item["order_id"]): item
            for item in bridge_command_store.list_order_close_operations()
        }
        for order in open_orders:
            order["close_operation"] = close_operations.get((
                order.get("exchange_name", "Bynex"), str(order.get("id"))
            ))
    return {
        "initialized": initialized,
        "open": open_orders,
        "closed": closed_orders,
        "pending_count": len(pending_ids),
        "pending_ids": pending_ids,
        "pending_orders": pending_orders,
        "updated_at": updated_at,
    }


def read_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as file:
            return json.load(file)
    except FileNotFoundError:
        return default
    except (json.JSONDecodeError, OSError):
        print("Warning: cannot read", os.path.basename(path), "- using defaults")
        return default


def atomic_write_json(path, data):
    directory = os.path.dirname(os.path.abspath(path))
    prefix = "." + os.path.basename(path) + "."
    temporary = None

    # Уникальный временный файл исключает конфликт между параллельными
    # обработчиками; отдельная блокировка сериализует замену целевых файлов.
    with atomic_write_lock:
        try:
            descriptor, temporary = tempfile.mkstemp(
                prefix=prefix,
                suffix=".tmp",
                dir=directory,
            )
            with os.fdopen(descriptor, "w", encoding="utf-8") as file:
                json.dump(data, file, ensure_ascii=False, indent=2)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary, path)
            temporary = None
        finally:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except FileNotFoundError:
                    pass


def load_secrets():
    data = read_json(SECRETS_FILE, {})
    return {
        "telegram_token": str(data.get("telegram_token", "")).strip(),
        "chat_id": str(data.get("chat_id", "")).strip(),
    }



def validate_config(candidate):
    if not isinstance(candidate, dict):
        raise ValueError("Некорректный формат конфигурации")

    interval = candidate.get("interval", 2)
    if (
        isinstance(interval, bool)
        or not isinstance(interval, (int, float))
        or not math.isfinite(interval)
    ):
        raise ValueError("Интервал должен быть числом")
    if int(interval) != interval or not 1 <= int(interval) <= 3600:
        raise ValueError("Интервал должен быть от 1 до 3600 секунд")

    auto_enabled = candidate.get("auto_enabled", False)
    if not isinstance(auto_enabled, bool):
        raise ValueError("Некорректное значение автообновления")

    orders_closed_limit = candidate.get("orders_closed_limit", 50)
    if (
        isinstance(orders_closed_limit, bool)
        or not isinstance(orders_closed_limit, (int, float))
        or not math.isfinite(orders_closed_limit)
        or int(orders_closed_limit) != orders_closed_limit
        or not 1 <= int(orders_closed_limit) <= 5000
    ):
        raise ValueError("Количество закрытых ордеров должно быть от 1 до 5000")

    cards = candidate.get("cards", [])
    if not isinstance(cards, list) or len(cards) > 100:
        raise ValueError("Некорректный список карточек")

    cleaned_cards = []
    seen_ids = set()
    for card in cards:
        if not isinstance(card, dict):
            raise ValueError("Некорректная карточка")
        card_id = str(card.get("id", "")).strip()
        pair = str(card.get("pair", "")).upper().strip()
        if not card_id or len(card_id) > 64 or card_id in seen_ids:
            raise ValueError("Идентификаторы карточек должны быть уникальными")
        if pair not in PAIRS:
            raise ValueError("Неподдерживаемая торговая пара: " + pair)
        seen_ids.add(card_id)

        clean_card = {"id": card_id, "pair": pair}
        for side in ("bid", "ask"):
            control = card.get(side, {})
            if not isinstance(control, dict):
                raise ValueError("Некорректный контроллер " + side.upper())
            raw_value = str(control.get("value", "")).strip()
            mode = str(control.get("mode", "order"))
            if mode not in ("order", "threshold"):
                raise ValueError("Некорректный режим " + side.upper())
            if raw_value:
                try:
                    value = float(raw_value.replace(",", "."))
                except ValueError:
                    raise ValueError("Некорректная контрольная цена " + side.upper())
                if not (value > 0 and value < float("inf")):
                    raise ValueError("Контрольная цена должна быть положительной")
            clean_card[side] = {"value": raw_value, "mode": mode}
        cleaned_cards.append(clean_card)

    result = {
        "revision": int(candidate.get("revision", 0)),
        "auto_enabled": auto_enabled,
        "interval": int(interval),
        "orders_closed_limit": int(orders_closed_limit),
        "cards": cleaned_cards,
    }

    arb = candidate.get("arbitrage") or {}
    if not isinstance(arb, dict):
        arb = {}
    raw_assets = arb.get("starting_assets")
    if not isinstance(raw_assets, list) or not raw_assets:
        raw_assets = [{
            "currency": arb.get("currency", "USDT"),
            "amount": arb.get("amount", 100),
        }]
    starting_assets = []
    allowed_currencies = SUPPORTED_STARTING_CURRENCIES
    for asset in raw_assets[:20]:
        if not isinstance(asset, dict):
            continue
        currency = str(asset.get("currency") or "").upper().strip()
        try:
            amount = float(asset.get("amount"))
        except (TypeError, ValueError):
            continue
        if currency in allowed_currencies and math.isfinite(amount) and amount > 0:
            starting_assets.append({"currency": currency, "amount": amount})
    if not starting_assets:
        starting_assets = [{"currency": "USDT", "amount": 100.0}]

    wallet_sync_enabled = arb.get("wallet_sync_enabled", True)
    if not isinstance(wallet_sync_enabled, bool):
        raise ValueError("Некорректный режим получения стартовых активов из кошелька")

    raw_minimums = arb.get("wallet_asset_minimums", {})
    if not isinstance(raw_minimums, dict):
        raw_minimums = {}
    wallet_asset_minimums = {}
    for currency in SUPPORTED_STARTING_CURRENCIES:
        try:
            minimum = float(raw_minimums.get(currency, 0) or 0)
        except (TypeError, ValueError):
            minimum = 0.0
        if not math.isfinite(minimum) or minimum < 0:
            minimum = 0.0
        wallet_asset_minimums[currency] = minimum

    raw_min_profit = arb.get("min_profit_by_currency", {})
    if not isinstance(raw_min_profit, dict):
        raw_min_profit = {}
    min_profit_by_currency = {}
    for currency in allowed_currencies:
        try:
            minimum_profit = float(raw_min_profit.get(currency, 0) or 0)
        except (TypeError, ValueError):
            raise ValueError("Минимальная прибыль должна быть числом: " + currency)
        if not math.isfinite(minimum_profit) or minimum_profit < 0:
            raise ValueError("Минимальная прибыль должна быть неотрицательной: " + currency)
        min_profit_by_currency[currency] = minimum_profit

    threshold_logic = str(arb.get("threshold_logic", "and")).lower().strip()
    if threshold_logic not in ("and", "or"):
        raise ValueError("Логика порогов должна быть И или ИЛИ")

    result["arbitrage"] = {
        "enabled": bool(arb.get("enabled", False)),
        "auto_execution_enabled": bool(arb.get("auto_execution_enabled", False)),
        "starting_assets": starting_assets,
        "wallet_sync_enabled": wallet_sync_enabled,
        "wallet_asset_minimums": wallet_asset_minimums,
        "min_profit_by_currency": min_profit_by_currency,
        "threshold_logic": threshold_logic,
        "fee": float(arb.get("fee") if arb.get("fee") is not None else 0.1),
        "min_margin": float(arb.get("min_margin") if arb.get("min_margin") is not None else 0.3),
    }
    if (
        not math.isfinite(result["arbitrage"]["fee"])
        or not (0 <= result["arbitrage"]["fee"] < 100)
    ):
        result["arbitrage"]["fee"] = 0.1
    if (
        not math.isfinite(result["arbitrage"]["min_margin"])
        or not (0 <= result["arbitrage"]["min_margin"] <= 100)
    ):
        result["arbitrage"]["min_margin"] = 0.3

    return result


def resolve_starting_assets(arb):
    """Return manual assets or wallet totals that meet each currency minimum."""
    if not arb.get("wallet_sync_enabled", True):
        return list(arb.get("starting_assets") or [])

    with lock:
        wallet_snapshot = {
            "assets": list(wallet_assets_state.get("assets") or []),
            "received_at": wallet_assets_state.get("received_at"),
        }

    raw_received_at = wallet_snapshot.get("received_at")
    if not raw_received_at:
        return []
    try:
        received_at = datetime.fromisoformat(str(raw_received_at).replace("Z", "+00:00"))
        if received_at.tzinfo is None:
            received_at = received_at.replace(tzinfo=timezone.utc)
        age_seconds = (datetime.now(timezone.utc) - received_at.astimezone(timezone.utc)).total_seconds()
    except (TypeError, ValueError, OverflowError):
        return []
    if age_seconds < -60 or age_seconds > WALLET_ASSETS_MAX_AGE_SECONDS:
        return []

    minimums = arb.get("wallet_asset_minimums") or {}
    wallet_by_currency = {}
    for asset in wallet_snapshot["assets"]:
        if not isinstance(asset, dict):
            continue
        currency = str(asset.get("currency") or "").upper().strip()
        if currency not in SUPPORTED_STARTING_CURRENCIES:
            continue
        wallet_by_currency[currency] = asset

    result = []
    for currency in ("USD", "USDT", "BYN"):
        asset = wallet_by_currency.get(currency)
        if asset is None:
            continue
        # Use the exact total already prepared for the «Остатки валют» panel.
        try:
            total = float(asset.get("total"))
            minimum = float(minimums.get(currency, 0) or 0)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(total) or total <= 0:
            continue
        if not math.isfinite(minimum) or minimum < 0 or total < minimum:
            continue
        result.append({"currency": currency, "amount": total})
    return result


def fetch_orderbook(pair):
    request = Request(
        API_BASE + pair,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
            "Referer": "https://bynex.io/",
        },
    )
    with urlopen(request, timeout=get_server_settings()["bynex_request_timeout_seconds"]) as response:
        data = json.loads(response.read().decode("utf-8"))

    bids = data.get("bids") or []
    asks = data.get("asks") or []
    if not bids or not asks:
        raise ValueError("Стакан пуст")

    bid_prices = [float(item["price"]) for item in bids]
    ask_prices = [float(item["price"]) for item in asks]
    best_bid = max(bid_prices)
    best_ask = min(ask_prices)
    if best_bid <= 0 or best_ask <= 0:
        raise ValueError("Некорректная цена в стакане")
    return best_bid, best_ask



def send_telegram_message(message):
    secret_data = load_secrets()
    token = secret_data["telegram_token"]
    chat_id = secret_data["chat_id"]
    if not token or not chat_id:
        print("TELEGRAM: не настроен, уведомление не отправлено.")
        with lock:
            monitor_metrics["telegram_failed"] += 1
        return False

    import urllib.parse
    body = urllib.parse.urlencode({
        "chat_id": chat_id,
        "text": message,
        "disable_web_page_preview": "true",
    }).encode("utf-8")
    request = Request(
        "https://api.telegram.org/bot" + token + "/sendMessage",
        data=body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=get_server_settings()["telegram_timeout_seconds"]) as response:
            result = json.loads(response.read().decode("utf-8"))
        if result.get("ok"):
            with lock:
                monitor_metrics["telegram_sent"] += 1
            return True

        with lock:
            monitor_metrics["telegram_failed"] += 1
        print("TELEGRAM: API вернул отказ; токен и URL скрыты.")
        return False
    except Exception as error:
        with lock:
            monitor_metrics["telegram_failed"] += 1
        # Не выводим str(error): исключение может содержать URL с токеном.
        print("TELEGRAM: ошибка отправки ({})".format(type(error).__name__))
        return False


def control_condition(side, mode, current_price, target):
    if side == "bid":
        return current_price < target if mode == "order" else current_price > target
    return current_price > target if mode == "order" else current_price < target


def fetch_full_orderbook(pair):
    request = Request(
        API_BASE + pair,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
            "Referer": "https://bynex.io/",
        },
    )
    total_started = time.perf_counter()
    wait_started = time.perf_counter()
    acquired = orderbook_upstream_semaphore.acquire(
        timeout=get_server_settings()["orderbook_semaphore_wait_seconds"]
    )
    record_timing("upstream_semaphore_wait", time.perf_counter() - wait_started, pair)
    if not acquired:
        raise TimeoutError("Timed out waiting for an upstream connection")
    try:
        http_started = time.perf_counter()
        with urlopen(request, timeout=get_server_settings()["bynex_request_timeout_seconds"]) as response:
            record_timing("upstream_http_headers", time.perf_counter() - http_started, pair)
            read_started = time.perf_counter()
            raw_data = response.read()
            record_timing("upstream_response_read", time.perf_counter() - read_started, pair)
        parse_started = time.perf_counter()
        data = json.loads(raw_data.decode("utf-8"))
        record_timing("upstream_json_parse", time.perf_counter() - parse_started, pair)
        return data.get("bids") or [], data.get("asks") or []
    finally:
        orderbook_upstream_semaphore.release()
        record_timing("upstream_fetch_total", time.perf_counter() - total_started, pair)


def refresh_orderbook(pair, max_age_seconds=0):
    """Return one full book from the shared cache, refreshing only this pair when stale."""
    normalized_pair = str(pair or "").upper().strip()

    def fetch():
        bids, asks = fetch_full_orderbook(normalized_pair)
        if not bids or not asks:
            raise ValueError("Стакан пуст")
        return {"bids": bids, "asks": asks}

    book, fetched = orderbook_cache.refresh(
        normalized_pair, fetch, max_age_seconds=max_age_seconds
    )
    return book["bids"], book["asks"], fetched


def build_arbitrage_edges(order_books, fee):
    edges = []
    for item in order_books:
        pair = item["pair"]
        book = item["book"]
        try:
            base, quote = pair.split("-")
        except ValueError:
            continue

        bids = sorted(
            [
                {"price": float(x["price"]), "volume": float(x["volume"])}
                for x in (book.get("bids") or [])
                if float(x.get("price", 0)) > 0 and float(x.get("volume", 0)) > 0
            ],
            key=lambda x: -x["price"],
        )
        asks = sorted(
            [
                {"price": float(x["price"]), "volume": float(x["volume"])}
                for x in (book.get("asks") or [])
                if float(x.get("price", 0)) > 0 and float(x.get("volume", 0)) > 0
            ],
            key=lambda x: x["price"],
        )
        if not bids or not asks:
            continue

        edges.append({
            "from": base, "to": quote, "pair": pair,
            "direction": "Продажа по BID", "levels": bids, "side": "sell", "fee": fee,
        })
        edges.append({
            "from": quote, "to": base, "pair": pair,
            "direction": "Покупка по ASK", "levels": asks, "side": "buy", "fee": fee,
        })
    return edges


def execute_arbitrage_edge(edge, amount):
    if not amount or amount <= 0:
        return None
    remaining = float(amount)
    gross_received = 0.0
    levels_used = []
    for level in edge["levels"]:
        if remaining <= 1e-12:
            break
        if edge["side"] == "sell":
            used_input = min(remaining, level["volume"])
            gross_output = used_input * level["price"]
        else:
            level_cost = level["volume"] * level["price"]
            used_input = min(remaining, level_cost)
            gross_output = used_input / level["price"]
        gross_received += gross_output
        remaining -= used_input
        levels_used.append({
            "price": level["price"],
            "input_amount": used_input,
            "gross_output": gross_output,
        })
    if remaining > amount * 1e-8:
        return None
    fee_amount = gross_received * edge["fee"]
    net_received = gross_received - fee_amount
    if edge["side"] == "sell":
        average_price = gross_received / amount
    else:
        average_price = amount / gross_received if gross_received else 0
    return {
        "input": float(amount),
        "gross_output": gross_received,
        "fee_amount": fee_amount,
        "fee_currency": edge["to"],
        "output": net_received,
        "average_price": average_price,
        "levels_used": levels_used,
    }


def find_arbitrage(edges, start_currency, start_amount, min_margin):
    routes = []
    if start_amount <= 0:
        return routes
    for first in edges:
        if first["from"] != start_currency:
            continue
        for second in edges:
            if second["from"] != first["to"] or second["pair"] == first["pair"]:
                continue
            if second["to"] == start_currency:
                continue
            for third in edges:
                if third["from"] != second["to"] or third["to"] != start_currency:
                    continue
                if third["pair"] in (first["pair"], second["pair"]):
                    continue

                result1 = execute_arbitrage_edge(first, start_amount)
                if result1 is None:
                    continue
                result2 = execute_arbitrage_edge(second, result1["output"])
                if result2 is None:
                    continue
                result3 = execute_arbitrage_edge(third, result2["output"])
                if result3 is None:
                    continue

                final = result3["output"]
                profit = final - start_amount
                margin = (final / start_amount - 1) * 100
                steps = []
                for edge, result in (
                    (first, result1), (second, result2), (third, result3)
                ):
                    steps.append({
                        "edge": {
                            "from": edge["from"],
                            "to": edge["to"],
                            "pair": edge["pair"],
                            "direction": edge["direction"],
                            "side": edge["side"],
                        },
                        "in": result["input"],
                        "out": result["output"],
                        "price": result["average_price"],
                        "gross_output": result["gross_output"],
                        "fee_amount": result["fee_amount"],
                        "fee_currency": result["fee_currency"],
                        "levels_used": result["levels_used"],
                    })
                routes.append({
                    "margin": margin,
                    "profit": profit,
                    "final": final,
                    "currency": start_currency,
                    "amount": float(start_amount),
                    "min_margin": float(min_margin),
                    "meets_threshold": margin >= min_margin,
                    "steps": steps,
                })
    routes.sort(key=lambda route: route["margin"], reverse=True)
    return routes


ARBITRAGE_PAIR_CANCELLATION_PRIORITY = (
    "SOL-USD",
    "SOL-USDT",
    "SOL-BYN",
    "BTC-USD",
    "BTC-USDT",
    "BTC-BYN",
    "ETH-USD",
    "ETH-USDT",
    "ETH-BYN",
    "LTC-USD",
    "LTC-USDT",
    "LTC-BYN",
    "USDT-USD",
    "USDT-BYN",
)
ARBITRAGE_PAIR_CANCELLATION_PRIORITY_INDEX = {
    pair: index for index, pair in enumerate(ARBITRAGE_PAIR_CANCELLATION_PRIORITY)
}


def select_arbitrage_orders_to_cancel(open_orders, currency,
                                      available_balance, required_amount):
    """Choose the minimum worst-ranked user orders needed to free one currency."""
    currency = str(currency or "").upper().strip()
    try:
        available = Decimal(str(available_balance))
        required = Decimal(str(required_amount))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("Некорректный доступный или требуемый баланс") from None
    if (
        not currency or not available.is_finite() or available < 0
        or not required.is_finite() or required <= 0
    ):
        raise ValueError("Некорректная валюта или сумма для освобождения баланса")
    if not isinstance(open_orders, list):
        raise ValueError("Ожидался список открытых ордеров")

    candidates_by_pair = {}
    for order in open_orders:
        if not isinstance(order, dict):
            continue
        pair = str(order.get("pair") or "").upper().strip()
        if "-" not in pair:
            continue
        order_id = str(order.get("id") or "").strip()
        remaining_value = order.get("rest")
        if remaining_value in (None, ""):
            remaining_value = order.get("remaining_amount")
        try:
            base, quote = pair.split("-", 1)
            price = Decimal(str(order.get("price")))
            remaining = Decimal(str(remaining_value))
        except (InvalidOperation, TypeError, ValueError):
            continue
        if not order_id.isdigit():
            continue
        side_value = " ".join(str(order.get(key) or "") for key in ("side", "order_type")).upper()
        if "SELL" in side_value:
            side = "SELL"
            locked_currency = base
            release = remaining
        elif "BUY" in side_value:
            side = "BUY"
            locked_currency = quote
            release = remaining * price * (Decimal("1") + DEFAULT_TAKER_FEE)
        else:
            continue
        if (
            locked_currency != currency or not price.is_finite() or price <= 0
            or not remaining.is_finite() or remaining <= 0
        ):
            continue
        candidates_by_pair.setdefault(pair, []).append({
            "id": order_id,
            "pair": pair,
            "side": side,
            "price": price,
            "remaining_amount": remaining,
            "release": release,
        })

    # Cancel pairs from worst to best empirical liquidity. Within each pair,
    # cancel the worst-priced order first (SELL: highest, BUY: lowest).
    pair_order = sorted(
        candidates_by_pair,
        key=lambda pair: ARBITRAGE_PAIR_CANCELLATION_PRIORITY_INDEX.get(
            pair, len(ARBITRAGE_PAIR_CANCELLATION_PRIORITY_INDEX)
        ),
    )
    candidates = []
    for pair in pair_order:
        pair_candidates = candidates_by_pair[pair]
        pair_candidates.sort(key=lambda item: (
            -item["price"] if item["side"] == "SELL" else item["price"],
            item["id"],
        ))
        candidates.extend(pair_candidates)
    selected = []
    released = Decimal("0")
    for candidate in candidates:
        if available + released >= required:
            break
        selected.append(candidate)
        released += candidate["release"]

    return {
        "currency": currency,
        "required_amount": str(required),
        "available_balance": str(available),
        "estimated_release": str(released),
        "available_after": str(available + released),
        "remaining_shortfall": str(max(Decimal("0"), required - available - released)),
        "sufficient": available + released >= required,
        "orders": [{
            "order_id": item["id"],
            "pair": item["pair"],
            "side": item["side"],
            "price": str(item["price"]),
            "remaining_amount": str(item["remaining_amount"]),
            "estimated_release": str(item["release"]),
        } for item in selected],
    }


def build_arbitrage_execution_plan(route):
    """Convert a calculated route into conservative, exchange-valid limit orders."""
    if not isinstance(route, dict) or not isinstance(route.get("steps"), list):
        raise ValueError("Некорректный арбитражный маршрут")
    currency = str(route.get("currency") or route.get("start_currency") or "").upper().strip()
    expected_end_currency = str(route.get("end_currency") or currency).upper().strip()
    try:
        start_amount = Decimal(str(route.get("amount", route.get("start_amount"))))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError("Некорректная стартовая сумма маршрута") from None
    if not currency or not start_amount.is_finite() or start_amount <= 0:
        raise ValueError("Некорректные стартовая валюта или сумма")

    planned_legs = []
    for index, step in enumerate(route["steps"]):
        if not isinstance(step, dict) or not isinstance(step.get("edge"), dict):
            raise ValueError("В маршруте отсутствует описание этапа")
        edge = step["edge"]
        pair = str(edge.get("pair") or "").upper().strip()
        side = str(edge.get("side") or "").lower().strip()
        input_currency = str(edge.get("from") or "").upper().strip()
        output_currency = str(edge.get("to") or "").upper().strip()
        if side not in ("buy", "sell") or not pair or not input_currency or not output_currency:
            raise ValueError("Некорректное направление этапа")
        levels = step.get("levels_used")
        if not isinstance(levels, list) or not levels:
            raise ValueError("Для этапа отсутствуют использованные уровни стакана")
        try:
            level_prices = [Decimal(str(level["price"])) for level in levels]
            input_amount = Decimal(str(step["in"]))
        except (KeyError, InvalidOperation, TypeError, ValueError):
            raise ValueError("Некорректные цены или объём этапа") from None
        if (
            input_amount <= 0
            or any(not price.is_finite() or price <= 0 for price in level_prices)
        ):
            raise ValueError("Цена и объём этапа должны быть положительными")
        rules = pair_rules(pair)
        decimals = int(rules["price_decimals"])
        quantum = Decimal("1").scaleb(-decimals)
        worst_price = (
            max(level_prices) if side == "buy" else min(level_prices)
        )
        rounding = ROUND_DOWN if side == "buy" else ROUND_UP
        limit_price = worst_price.quantize(quantum, rounding=rounding)
        price_text = format(limit_price.normalize(), "f")
        normalized = normalize_order_request(
            pair, side.upper(), price_text, str(input_amount),
            source="server_trigger", taker_fee=DEFAULT_TAKER_FEE,
        )
        planned_legs.append({
            "leg_index": index,
            "pair": pair,
            "side": side.upper(),
            "input_currency": input_currency,
            "output_currency": output_currency,
            "input_amount": str(input_amount),
            "requested_amount": normalized["base_amount"],
            "requested_price": price_text,
            "amount_currency": normalized["amount_currency"],
            "expected_output": str(step.get("out")),
            "expected_gross_output": str(step.get("gross_output")),
            "forecast_step": step,
        })

    if not planned_legs or len(planned_legs) > 3:
        raise ValueError("Маршрут должен содержать от одного до трёх этапов")
    if planned_legs[-1]["output_currency"] != expected_end_currency:
        raise ValueError("Последний этап маршрута не возвращает целевую валюту")
    return {
        "start_currency": currency,
        "end_currency": expected_end_currency,
        "start_amount": str(start_amount),
        "forecast": dict(route),
        "legs": planned_legs,
    }


def is_live_test_execution(execution):
    snapshot = execution.get("config_snapshot") if isinstance(execution, dict) else {}
    return isinstance(snapshot, dict) and snapshot.get("execution_mode") == "live_test"


def live_test_route_is_exact(route):
    if not isinstance(route, dict) or str(route.get("currency") or "").upper() != "USDT":
        return False
    try:
        if Decimal(str(route.get("amount"))) != Decimal("2"):
            return False
    except (InvalidOperation, TypeError, ValueError):
        return False
    expected = [("USDT-USD", "sell", "USDT", "USD"), ("SOL-USD", "buy", "USD", "SOL"), ("SOL-USDT", "sell", "SOL", "USDT")]
    steps = route.get("steps")
    if not isinstance(steps, list) or len(steps) != 3:
        return False
    for step, target in zip(steps, expected):
        edge = step.get("edge") if isinstance(step, dict) else None
        if not isinstance(edge, dict):
            return False
        actual = (str(edge.get("pair") or "").upper(), str(edge.get("side") or "").lower(), str(edge.get("from") or "").upper(), str(edge.get("to") or "").upper())
        if actual != target:
            return False
    return True


def build_live_test_route(order_books, fee):
    edges = build_arbitrage_edges(order_books, fee)
    routes = find_arbitrage(edges, "USDT", 2.0, -100000.0)
    return next((route for route in routes if live_test_route_is_exact(route)), None)


def persist_arbitrage_execution_plan(route, config_snapshot, execution_mode="auto"):
    """Persist a normal auto chain or the strictly bounded 2 USDT live test."""
    if not isinstance(config_snapshot, dict):
        raise ValueError("Некорректный снимок конфигурации")
    with lock:
        live_config_snapshot = (
            json.loads(json.dumps(config))
            if isinstance(config, dict) else config_snapshot
        )
    arb = live_config_snapshot.get("arbitrage")
    live_test = execution_mode == "live_test"
    if execution_mode not in ("auto", "live_test", "manual") or not isinstance(arb, dict):
        raise ValueError("Некорректный режим или настройки исполнения")
    if live_test:
        if arb.get("auto_execution_enabled", False):
            raise ValueError("Перед тестом выключите обычное автоисполнение")
        if not live_test_route_is_exact(route):
            raise ValueError("Тест разрешает только цепочку USDT → USD → SOL → USDT на 2 USDT")
        live_config_snapshot["execution_mode"] = "live_test"
    elif execution_mode == "manual":
        try:
            route_profit = float(route.get("profit"))
        except (AttributeError, TypeError, ValueError):
            raise ValueError("Некорректная прибыль маршрута") from None
        if not math.isfinite(route_profit) or route_profit <= 0:
            raise ValueError("Ручное исполнение разрешено только для цепочки с прибылью больше нуля")
        live_config_snapshot["execution_mode"] = "manual"
    else:
        if not arb.get("auto_execution_enabled", False):
            raise ValueError("Автоисполнение арбитража выключено")
        try:
            route_profit = float(route.get("profit"))
        except (AttributeError, TypeError, ValueError):
            raise ValueError("Некорректная прибыль маршрута") from None
        if not math.isfinite(route_profit) or route_profit <= 0 or not arbitrage_route_meets_threshold(route, arb):
            raise ValueError("Маршрут не соответствует условиям автоисполнения")
    if arbitrage_execution_store is None:
        raise RuntimeError("Хранилище автоисполнения не инициализировано")

    plan = build_arbitrage_execution_plan(route)
    if len(plan["legs"]) != 3:
        raise ValueError("Новая арбитражная цепочка должна содержать три этапа")
    with lock:
        latest_config_snapshot = (
            json.loads(json.dumps(config))
            if isinstance(config, dict) else live_config_snapshot
        )
        latest_arb = latest_config_snapshot.get("arbitrage") or {}
        if live_test:
            if latest_arb.get("auto_execution_enabled", False) or not live_test_route_is_exact(route):
                raise ValueError("Тестовый запуск больше не соответствует безопасным условиям")
            latest_config_snapshot["execution_mode"] = "live_test"
        elif execution_mode == "manual":
            try:
                route_profit = float(route.get("profit"))
            except (AttributeError, TypeError, ValueError):
                raise ValueError("Некорректная прибыль маршрута") from None
            if not math.isfinite(route_profit) or route_profit <= 0:
                raise ValueError("Ручное исполнение разрешено только для цепочки с прибылью больше нуля")
            latest_config_snapshot["execution_mode"] = "manual"
        else:
            if not latest_arb.get("auto_execution_enabled", False):
                raise ValueError("Автоисполнение арбитража выключено")
            if not arbitrage_route_meets_threshold(route, latest_arb):
                raise ValueError("Маршрут больше не соответствует актуальным порогам")
        execution = arbitrage_execution_store.create_execution(
            plan["start_currency"],
            plan["start_amount"],
            route,
            dict(route),
            latest_config_snapshot,
        )
    execution_id = execution["execution_id"]
    try:
        for leg in plan["legs"]:
            arbitrage_execution_store.add_leg(
                execution_id,
                leg["leg_index"],
                leg["pair"],
                leg["side"],
                leg["input_currency"],
                leg["output_currency"],
                leg["requested_amount"],
                leg["requested_price"],
                facts={
                    "input_amount": leg["input_amount"],
                    "amount_currency": leg["amount_currency"],
                    "expected_output": leg["expected_output"],
                    "expected_gross_output": leg["expected_gross_output"],
                    "forecast_limit_price": leg["requested_price"],
                    "forecast_step": leg["forecast_step"],
                },
            )
        persisted = arbitrage_execution_store.set_execution_state(
            execution_id, "preparing_balance",
            reason="execution_plan_persisted",
            current_leg=0,
        )
        arbitrage_execution_wake_event.set()
        return persisted
    except Exception as error:
        try:
            arbitrage_execution_store.set_execution_state(
                execution_id, "paused",
                reason="execution_plan_persistence_failed",
                current_leg=0,
                details={"error": str(error)[:500]},
            )
        except Exception:
            pass
        raise


def advance_arbitrage_plan_persistence():
    """Finish a chain plan interrupted before its first external action."""
    if arbitrage_execution_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("state") != "created":
        return {"advanced": False, "reason": "no_incomplete_execution_plan"}

    try:
        plan = build_arbitrage_execution_plan(
            execution.get("route_snapshot") or {}
        )
        planned_legs = plan.get("legs")
        if len(planned_legs or []) != 3:
            raise ValueError("В сохранённом плане должно быть ровно три этапа")
        existing = {
            int(item.get("leg_index", -1)): item
            for item in execution.get("legs", [])
        }
        if any(index not in range(3) for index in existing):
            raise ValueError("В сохранённом плане обнаружен лишний этап")

        for planned in planned_legs:
            index = int(planned["leg_index"])
            current = existing.get(index)
            if current is not None:
                expected = (
                    str(planned["pair"]).upper(),
                    str(planned["side"]).upper(),
                    str(planned["input_currency"]).upper(),
                    str(planned["output_currency"]).upper(),
                    str(planned["requested_amount"]),
                    str(planned["requested_price"]),
                )
                actual = (
                    str(current.get("pair") or "").upper(),
                    str(current.get("side") or "").upper(),
                    str(current.get("input_currency") or "").upper(),
                    str(current.get("output_currency") or "").upper(),
                    str(current.get("requested_amount")),
                    str(current.get("requested_price")),
                )
                if (
                    actual != expected
                    or current.get("state") != "pending"
                    or current.get("request_id")
                    or current.get("order_id")
                ):
                    raise ValueError("Сохранённый этап не совпадает с исходным планом")
                continue
            arbitrage_execution_store.add_leg(
                execution["execution_id"],
                index,
                planned["pair"],
                planned["side"],
                planned["input_currency"],
                planned["output_currency"],
                planned["requested_amount"],
                planned["requested_price"],
                facts={
                    "input_amount": planned["input_amount"],
                    "amount_currency": planned["amount_currency"],
                    "expected_output": planned["expected_output"],
                    "expected_gross_output": planned["expected_gross_output"],
                    "forecast_limit_price": planned["requested_price"],
                    "forecast_step": planned["forecast_step"],
                },
            )

        latest = arbitrage_execution_store.get_execution(execution["execution_id"])
        if len(latest.get("legs") or []) != 3:
            raise ValueError("Не удалось восстановить все этапы плана")
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"],
            "preparing_balance",
            reason="execution_plan_recovered",
            current_leg=0,
        )
        return {"advanced": True, "reason": "execution_plan_recovered"}
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"],
            "paused",
            reason="execution_plan_recovery_failed",
            current_leg=0,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "reason": "execution_plan_recovery_failed"}


def finalize_arbitrage_user_cancelled(execution_id, current_leg, reason="user_cancelled"):
    execution = arbitrage_execution_store.get_execution(execution_id)
    completed = []
    fees = {}
    residual_assets = {}
    for leg in (execution or {}).get("legs", [])[:int(current_leg) + 1]:
        facts = dict(leg.get("facts") or {})
        completed.append({
            "leg_index": leg["leg_index"],
            "pair": leg["pair"],
            "side": leg["side"],
            "state": leg["state"],
            "facts": facts,
            "transactions": leg.get("transactions", []),
        })
        leg_fees = facts.get("actual_fees") or {}
        if not leg_fees:
            transaction_fees = {}
            for transaction in leg.get("transactions", []):
                currency = str(transaction.get("fee_currency") or "").upper()
                try:
                    amount = Decimal(str(transaction.get("fee") or "0"))
                except (InvalidOperation, ValueError, TypeError):
                    continue
                if currency and amount.is_finite() and amount > 0:
                    transaction_fees[currency] = (
                        Decimal(transaction_fees.get(currency, "0")) + amount
                    )
            leg_fees = transaction_fees
        for currency, amount in leg_fees.items():
            fees[currency] = (
                Decimal(fees.get(currency, "0")) + Decimal(str(amount))
            )
        residual_currency = str(facts.get("unspent_input_currency") or "").upper()
        try:
            residual_amount = Decimal(str(facts.get("unspent_input_amount") or "0"))
        except (InvalidOperation, ValueError, TypeError):
            residual_amount = Decimal("0")
        if residual_currency and residual_amount > 0:
            residual_assets[residual_currency] = (
                Decimal(residual_assets.get(residual_currency, "0"))
                + residual_amount
            )
    actual_result = {
        "completed_legs": len(completed),
        "legs": completed,
        "fees": {currency: str(amount) for currency, amount in fees.items()},
        "residual_assets": {
            currency: str(amount) for currency, amount in residual_assets.items()
        },
        "profit": None,
        "profit_currency": None,
        "reason": reason,
    }
    return arbitrage_execution_store.finalize_execution(
        execution_id, False, actual_result, stop_reason=reason
    )


def format_arbitrage_currency_amount(value, currency):
    """Format displayed amounts with the same currency precision as wallet balances."""
    if value is None or value == "":
        return "—"
    currency = str(currency or "").upper()
    precision = {"ETH": 4, "LTC": 3, "SOL": 3, "USD": 2, "USDT": 2, "BYN": 2}
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return str(value)
    if not number.is_finite():
        return str(value)
    digits = precision.get(currency, 10)
    rounded = number.quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
    formatted = format(rounded, "f")
    if currency in precision:
        return formatted
    return formatted.rstrip("0").rstrip(".") if "." in formatted else formatted


def format_arbitrage_execution_notification(payload):
    execution_id = str(payload.get("execution_id") or "")
    result_status = str(payload.get("result_status") or "Неуспех")
    start_currency = str(payload.get("start_currency") or "")
    start_amount = str(payload.get("start_amount") or "")
    stop_reason = str(payload.get("stop_reason") or "")
    lines = [
        "Автоарбитраж: {}".format(result_status),
        "ID: {}".format(execution_id),
        "Старт: {} {}".format(format_arbitrage_currency_amount(start_amount, start_currency), start_currency),
    ]
    legs = payload.get("legs") or []
    cancelled_orders = []
    for leg in legs:
        facts = leg.get("facts") or {}
        cancelled_orders.extend(facts.get("balance_cancelled_orders") or [])
    if cancelled_orders:
        lines.append("Отменённые ордера для освобождения баланса:")
        for item in cancelled_orders:
            pair = str(item.get("pair") or "—")
            base_currency = pair.split("-", 1)[0] if "-" in pair else ""
            amount_text = "{} {}".format(
                format_arbitrage_currency_amount(item.get("remaining_amount", "—"), base_currency), base_currency
            ).strip()
            lines.append("№{} — {} — {}".format(
                item.get("order_id", "—"), pair, amount_text
            ))
    price_lines = []
    for leg in legs:
        facts = leg.get("facts") or {}
        price = facts.get("forecast_limit_price") or leg.get("requested_price")
        if price:
            price_lines.append(
                "{} {}: {}".format(leg.get("side"), leg.get("pair"), price)
            )
    if price_lines:
        lines.append("Расчётные лимитные цены:")
        lines.extend(
            "{}. {}".format(index, item)
            for index, item in enumerate(price_lines, start=1)
        )

    actual = payload.get("actual_result") or {}
    if result_status == "Успех":
        lines.extend([
            "Фактически потрачено: {} {}".format(
                format_arbitrage_currency_amount(actual.get("spent_start_amount", "—"), start_currency), start_currency
            ),
            "Получено по последнему этапу: {} {}".format(
                format_arbitrage_currency_amount(actual.get("final_start_currency_amount", "—"), start_currency), start_currency
            ),
            "Остаток стартовой валюты: {} {}".format(
                format_arbitrage_currency_amount(actual.get("unspent_start_currency_amount", "—"), start_currency), start_currency
            ),
            "Итоговый баланс стартовой валюты: {} {}".format(
                format_arbitrage_currency_amount(actual.get(
                    "ending_start_currency_balance",
                    actual.get("final_start_currency_amount", "—"),
                ), start_currency), start_currency
            ),
            "Объём расчёта P/L: {}".format(
                "только завершённая часть" if actual.get("profit_scope") == "completed_portion_only"
                else "полный цикл в стартовой валюте"
            ),
            "Результат: {} {}".format(
                format_arbitrage_currency_amount(actual.get("profit", "—"), actual.get("profit_currency", start_currency)),
                actual.get("profit_currency", start_currency)
            ),
        ])
    else:
        lines.append("Цепочка остановлена: {}".format(
            stop_reason or actual.get("reason") or "неизвестная причина"
        ))
        lines.append("Фактическая прибыль/убыток не рассчитывались.")

    fees = actual.get("fees") or {}
    if fees:
        lines.append("Фактические комиссии:")
        lines.extend(
            "{} {}".format(format_arbitrage_currency_amount(amount, currency), currency)
            for currency, amount in sorted(fees.items())
        )
    residual_assets = actual.get("residual_assets") or {}
    if residual_assets:
        lines.append("Остатки активов после частичных исполнений:")
        lines.extend(
            "{} {}".format(format_arbitrage_currency_amount(amount, currency), currency)
            for currency, amount in sorted(residual_assets.items())
        )
    return "\n".join(lines)[:3900]


def dispatch_arbitrage_execution_notifications():
    if arbitrage_execution_store is None:
        return 0
    pending = arbitrage_execution_store.list_pending_execution_notifications()
    processed = 0
    for item in pending:
        execution_id = item["execution_id"]
        notification_type = item["notification_type"]
        if not telegram_notification_enabled(notification_type):
            arbitrage_execution_store.mark_execution_notification(
                execution_id, notification_type, "skipped"
            )
            processed += 1
            continue
        try:
            message = format_arbitrage_execution_notification(item["payload"])
            sent = send_telegram_message(message)
            arbitrage_execution_store.mark_execution_notification(
                execution_id,
                notification_type,
                "sent" if sent else "queued",
                None if sent else "telegram_send_not_confirmed",
            )
            if sent:
                processed += 1
        except Exception as error:
            arbitrage_execution_store.mark_execution_notification(
                execution_id, notification_type, "queued", str(error)
            )
    return processed


def advance_arbitrage_cancellation():
    """Honor a user stop request without allowing another leg to be placed."""
    if arbitrage_execution_store is None or bridge_command_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("stop_reason") != "user_cancel_requested":
        return {"advanced": False, "reason": "no_user_cancel_request"}

    leg_index = int(execution.get("current_leg", 0))
    leg = next((
        item for item in execution.get("legs", [])
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if leg is None:
        finalize_arbitrage_user_cancelled(
            execution["execution_id"], leg_index
        )
        return {"advanced": True, "reason": "chain_cancelled"}

    facts = dict(leg.get("facts") or {})
    funding_cancel_id = str(facts.get("balance_cancel_order_id") or "").strip()
    if funding_cancel_id:
        operation = bridge_command_store.get_order_close_operation(
            "Bynex", funding_cancel_id
        )
        if operation is None or operation.get("state") == "retryable":
            try:
                request_order_close("Bynex", funding_cancel_id, source="arbitrage")
            except Exception as error:
                arbitrage_execution_store.set_execution_state(
                    execution["execution_id"], "paused",
                    reason="user_cancel_funding_order_recovery_failed",
                    current_leg=leg_index,
                    details={"error": str(error)[:500]},
                )
                return {"advanced": False, "reason": "funding_cancel_recovery_failed"}
            return {"advanced": True, "reason": "funding_cancel_requeued"}
        if operation.get("state") == "confirmed":
            finalize_arbitrage_user_cancelled(
                execution["execution_id"], leg_index,
                reason="user_cancelled_after_funding_order_release",
            )
            return {"advanced": True, "reason": "chain_cancelled"}
        if operation.get("state") == "rejected":
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="user_cancel_funding_order_rejected",
                current_leg=leg_index,
            )
            return {"advanced": False, "reason": "funding_cancel_rejected"}
        return {"advanced": False, "reason": "waiting_for_funding_order_cancel"}

    order_id = str(leg.get("order_id") or "").strip()
    if order_id:
        if leg.get("state") in ("filled", "partially_filled_cancelled", "cancelled"):
            finalize_arbitrage_user_cancelled(
                execution["execution_id"], leg_index
            )
            return {"advanced": True, "reason": "chain_cancelled"}
        if leg.get("state") != "cancel_requested":
            arbitrage_execution_store.set_leg_state(
                execution["execution_id"], leg_index, "cancel_requested",
                facts={"cancel_reason": "user_cancel_requested"},
            )
        if execution.get("state") != "cancelling_remainder":
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "cancelling_remainder",
                reason="user_cancel_requested",
                current_leg=leg_index,
            )
        operation = bridge_command_store.get_order_close_operation(
            "Bynex", order_id
        )
        if operation is None or operation.get("state") == "retryable":
            try:
                cancel = request_order_close(
                    "Bynex", order_id, source="arbitrage"
                )
                return {
                    "advanced": True,
                    "reason": "active_order_cancel_queued",
                    "order_id": order_id,
                    "cancel_operation": cancel.get("operation"),
                }
            except Exception as error:
                arbitrage_execution_store.set_execution_state(
                    execution["execution_id"], "paused",
                    reason="user_cancel_order_request_failed",
                    current_leg=leg_index,
                    details={"error": str(error)[:500]},
                )
                return {"advanced": False, "reason": "active_order_cancel_failed"}
        if operation.get("state") == "rejected":
            progress = arbitrage_execution_store.get_leg_fill_progress(
                execution["execution_id"], leg_index
            )
            if progress["fully_filled"]:
                finalize_arbitrage_user_cancelled(
                    execution["execution_id"], leg_index
                )
                return {"advanced": True, "reason": "chain_cancelled"}
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="user_cancel_order_rejected",
                current_leg=leg_index,
            )
            return {"advanced": False, "reason": "active_order_cancel_rejected"}
        return {"advanced": False, "reason": "waiting_for_active_order_cancel"}

    request_id = str(leg.get("request_id") or "").strip()
    if request_id:
        command = bridge_command_store.get(request_id)
        if command is None:
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="user_cancel_waiting_unknown_placement",
                current_leg=leg_index,
            )
            return {"advanced": False, "reason": "placement_state_unknown"}
        status = command.get("status")
        if status in ("queued", "sent", "received", "running"):
            return {"advanced": False, "reason": "waiting_for_inflight_placement"}
        if status == "succeeded":
            reconcile_arbitrage_placement_result(
                request_id, "succeeded",
                result=command.get("result"), error=command.get("error"),
            )
            return {"advanced": True, "reason": "placement_result_reconciled_for_cancel"}
        reconcile_arbitrage_placement_result(
            request_id,
            "failed" if status == "failed" else "uncertain",
            result=command.get("result"),
            error=command.get("error"),
        )
        latest = arbitrage_execution_store.get_execution(execution["execution_id"])
        if latest and latest.get("state") == "paused":
            return {"advanced": False, "reason": "placement_state_uncertain"}
        finalize_arbitrage_user_cancelled(
            execution["execution_id"], leg_index
        )
        return {"advanced": True, "reason": "chain_cancelled"}

    finalize_arbitrage_user_cancelled(execution["execution_id"], leg_index)
    return {"advanced": True, "reason": "chain_cancelled"}


def _request_arbitrage_chain_cancel_unlocked(execution_id):
    """Persist the stop intent first; cancellation is reconciled asynchronously."""
    if arbitrage_execution_store is None:
        raise RuntimeError("Хранилище автоисполнения не инициализировано")
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("execution_id") != str(execution_id):
        raise ValueError("Активная арбитражная цепочка не найдена")
    if execution.get("stop_reason") == "user_cancel_requested":
        return advance_arbitrage_cancellation()
    arbitrage_execution_store.set_execution_state(
        execution["execution_id"], "cancel_requested",
        reason="user_cancel_requested",
        current_leg=int(execution.get("current_leg", 0)),
    )
    arbitrage_execution_wake_event.set()
    return advance_arbitrage_cancellation()


def request_arbitrage_chain_cancel(execution_id):
    with arbitrage_execution_lock:
        return _request_arbitrage_chain_cancel_unlocked(execution_id)


def _request_arbitrage_chain_force_cancel_unlocked(execution_id):
    """Force-finalize only an execution with no placement intent or exchange fills."""
    if arbitrage_execution_store is None:
        raise RuntimeError("Хранилище автоисполнения не инициализировано")
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("execution_id") != str(execution_id):
        raise ValueError("Активная арбитражная цепочка не найдена")
    return arbitrage_execution_store.force_cancel_execution(
        execution_id, reason="force_cancelled_by_user"
    )


def request_arbitrage_chain_force_cancel(execution_id):
    with arbitrage_execution_lock:
        result = _request_arbitrage_chain_force_cancel_unlocked(execution_id)
    wake_event.set()
    return result


def _request_arbitrage_chain_resume_unlocked(execution_id):
    """Persist a resume request; the event-driven execution worker rechecks profitability."""
    if arbitrage_execution_store is None:
        raise RuntimeError("Хранилище автоисполнения не инициализировано")
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("execution_id") != str(execution_id):
        raise ValueError("Активная арбитражная цепочка не найдена")
    if execution.get("state") != "paused":
        raise ValueError("Продолжить можно только приостановленную цепочку")
    if execution.get("stop_reason") == "user_cancel_requested":
        raise ValueError("Отменённую пользователем цепочку нельзя продолжить")
    current_leg_index = int(execution.get("current_leg", 0))
    legs = execution.get("legs", [])
    current_leg = next((
        item for item in legs
        if int(item.get("leg_index", -1)) == current_leg_index
    ), None)
    if current_leg is None:
        raise ValueError("Текущий этап цепочки не найден")

    if current_leg.get("state") in ("filled", "partially_filled_cancelled"):
        current_facts = dict(current_leg.get("facts") or {})
        if (
            current_facts.get("actual_flow_reconciled") is not True
            or not current_facts.get("actual_net_output")
            or not current_facts.get("cost_basis_start_currency")
        ):
            raise ValueError("Фактический результат предыдущего этапа ещё не подтверждён")
        leg_index = current_leg_index + 1
    else:
        leg_index = current_leg_index

    leg = next((
        item for item in legs
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if (
        leg is None
        or leg.get("order_id")
        or leg.get("request_id")
        or (leg.get("facts") or {}).get("balance_cancel_order_id")
        or leg.get("state") not in ("pending", "paused")
    ):
        raise ValueError("Состояние этапа не позволяет безопасно возобновить цепочку")
    arbitrage_execution_store.set_execution_state(
        execution["execution_id"], "resume_requested",
        reason="user_resume_requested",
        current_leg=leg_index,
    )
    arbitrage_execution_wake_event.set()
    return {"accepted": True, "execution_id": execution["execution_id"]}


def request_arbitrage_chain_resume(execution_id):
    with arbitrage_execution_lock:
        return _request_arbitrage_chain_resume_unlocked(execution_id)


def advance_arbitrage_resume(order_books, arbitrage_settings):
    """Resume only after a fresh profitable calculation of the remaining route."""
    if arbitrage_execution_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if (
        not execution
        or execution.get("state") != "resume_requested"
        or execution.get("stop_reason") != "user_resume_requested"
    ):
        return {"advanced": False, "reason": "no_resume_request"}

    leg_index = int(execution.get("current_leg", 0))
    legs = execution.get("legs") or []
    leg = next((
        item for item in legs
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if (
        leg is None or leg.get("order_id") or leg.get("request_id")
        or (leg.get("facts") or {}).get("balance_cancel_order_id")
        or leg.get("state") not in ("pending", "paused")
    ):
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="resume_rejected_unresolved_external_action",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "unresolved_external_action"}

    route_steps = (
        (execution.get("route_snapshot") or {}).get("steps") or []
    )
    remaining_steps = route_steps[leg_index:]
    if leg_index == 0:
        input_currency = execution["start_currency"]
        input_amount = Decimal(str(execution["start_amount"]))
        cost_basis = input_amount
    else:
        previous_facts = dict(legs[leg_index - 1].get("facts") or {})
        try:
            input_currency = str(legs[leg_index - 1]["output_currency"]).upper()
            input_amount = Decimal(str(previous_facts["actual_net_output"]))
            cost_basis = Decimal(str(previous_facts["cost_basis_start_currency"]))
        except (KeyError, InvalidOperation, TypeError, ValueError):
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="resume_actual_basis_unavailable",
                current_leg=leg_index,
            )
            return {"advanced": False, "reason": "resume_actual_basis_unavailable"}

    required_pairs = {
        str((step.get("edge") or {}).get("pair") or "").upper()
        for step in remaining_steps if isinstance(step, dict)
    }
    available_pairs = {
        str(item.get("pair") or "").upper()
        for item in (order_books or []) if isinstance(item, dict)
    }
    if not required_pairs.issubset(available_pairs):
        return {"advanced": False, "reason": "waiting_for_fresh_orderbooks"}

    fee_rate = float((arbitrage_settings or {}).get("fee", 0.1)) / 100.0
    recalculated = recalculate_arbitrage_remaining_route(
        remaining_steps,
        order_books,
        input_currency,
        input_amount,
        fee_rate,
        end_currency=execution["start_currency"],
        reference_amount=cost_basis,
    )
    if (
        recalculated is None
        or recalculated["profit"] is None
        or recalculated["profit"] <= 0
        or not arbitrage_route_meets_threshold({
            "currency": execution["start_currency"],
            "profit": recalculated["profit"],
            "margin": recalculated["margin"],
        }, arbitrage_settings or {})
    ):
        completed_legs = []
        resume_fees = {}
        resume_residuals = {}
        for completed_leg in legs[:leg_index]:
            completed_facts = dict(completed_leg.get("facts") or {})
            completed_legs.append({
                "leg_index": completed_leg["leg_index"],
                "pair": completed_leg["pair"],
                "side": completed_leg["side"],
                "state": completed_leg["state"],
                "facts": completed_facts,
                "transactions": completed_leg.get("transactions", []),
            })
            for currency, amount in (completed_facts.get("actual_fees") or {}).items():
                resume_fees[currency] = (
                    Decimal(resume_fees.get(currency, "0")) + Decimal(str(amount))
                )
            residual_currency = str(
                completed_facts.get("unspent_input_currency") or ""
            ).upper()
            residual_amount = Decimal(str(
                completed_facts.get("unspent_input_amount") or "0"
            ))
            if residual_currency and residual_amount > 0:
                resume_residuals[residual_currency] = (
                    Decimal(resume_residuals.get(residual_currency, "0"))
                    + residual_amount
                )
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"],
            False,
            {
                "completed_legs": len(completed_legs),
                "legs": completed_legs,
                "fees": {
                    currency: str(amount)
                    for currency, amount in resume_fees.items()
                },
                "residual_assets": {
                    currency: str(amount)
                    for currency, amount in resume_residuals.items()
                },
                "profit": None,
                "profit_currency": None,
                "reason": "resume_route_not_profitable",
            },
            stop_reason="resume_route_not_profitable",
        )
        return {"advanced": True, "reason": "resume_route_not_profitable"}

    try:
        plan = build_arbitrage_execution_plan(recalculated)
        for offset, planned_leg in enumerate(plan["legs"], start=leg_index):
            arbitrage_execution_store.update_pending_leg_plan(
                execution["execution_id"],
                offset,
                planned_leg["requested_amount"],
                planned_leg["requested_price"],
                facts={
                    "input_amount": planned_leg["input_amount"],
                    "amount_currency": planned_leg["amount_currency"],
                    "expected_output": planned_leg["expected_output"],
                    "expected_gross_output": planned_leg["expected_gross_output"],
                    "forecast_limit_price": planned_leg["requested_price"],
                    "latest_calculation": planned_leg["forecast_step"],
                    "balance_ready": False,
                    "balance_attempt": 0,
                    "balance_request_id": "",
                    "balance_cancel_order_id": "",
                },
            )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="resume_plan_update_failed",
            current_leg=leg_index,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "reason": "resume_plan_update_failed"}

    arbitrage_execution_store.set_execution_state(
        execution["execution_id"], "preparing_balance",
        reason="user_resumed_after_profitable_recalculation",
        current_leg=leg_index,
        details={
            "recalculated_profit": recalculated["profit"],
            "recalculated_margin": recalculated["margin"],
        },
    )
    return {
        "advanced": True,
        "reason": "resumed_after_profitable_recalculation",
        "remaining_route": recalculated,
    }


def advance_arbitrage_inactivity_timeout():
    """Cancel an open arbitrage order after the configured no-new-fill interval."""
    if arbitrage_execution_store is None or bridge_command_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if not execution:
        return {"advanced": False, "reason": "no_active_execution"}
    leg_index = int(execution.get("current_leg", 0))
    leg = next((
        item for item in execution.get("legs", [])
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if leg is None:
        return {"advanced": False, "reason": "current_leg_missing"}

    stop_reason = execution.get("stop_reason")
    if execution.get("state") == "cancelling_remainder" and stop_reason == "no_new_transactions_timeout":
        # Recover a crash after the confirmed cancel and durable leg-state write,
        # but before the parent execution was advanced.
        if leg.get("state") in ("cancelled", "filled", "partially_filled_cancelled"):
            leg_facts = leg.get("facts") if isinstance(leg.get("facts"), dict) else {}
            if (
                leg.get("state") == "cancelled"
                and not isinstance(leg_facts.get("order_history_confirmation"), dict)
            ):
                # Recover legacy/provisional cancellations without treating
                # open-order-list absence as an authoritative terminal result.
                arbitrage_execution_store.set_execution_state(
                    execution["execution_id"], "paused",
                    reason="awaiting_order_history_confirmation",
                    current_leg=leg_index,
                )
                return {
                    "advanced": False,
                    "reason": "waiting_for_order_history_confirmation",
                }
            progress = arbitrage_execution_store.get_leg_fill_progress(
                execution["execution_id"], leg_index
            )
            if leg.get("state") == "cancelled" and Decimal(progress["filled_amount"]) <= 0:
                arbitrage_execution_store.finalize_execution(
                    execution["execution_id"], False, {},
                    stop_reason="order_cancelled_without_fills",
                )
                return {"advanced": True, "reason": "order_cancelled_without_fills"}
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "reconciling",
                reason="remainder_cancelled",
                current_leg=leg_index,
            )
            return {"advanced": True, "reason": "remainder_cancelled"}

        order_id = str(leg.get("order_id") or "").strip()
        if not order_id:
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="remainder_cancel_order_id_missing",
                current_leg=leg_index,
            )
            return {"advanced": False, "reason": "remainder_cancel_order_id_missing"}
        operation = bridge_command_store.get_order_close_operation(
            "Bynex", order_id
        )
        if operation is None:
            try:
                request_order_close("Bynex", order_id, source="arbitrage")
                return {"advanced": True, "reason": "remainder_cancel_requeued"}
            except Exception as error:
                return {
                    "advanced": False,
                    "reason": "remainder_cancel_enqueue_pending",
                    "error": str(error)[:500],
                }
        if operation.get("state") == "rejected":
            progress = arbitrage_execution_store.get_leg_fill_progress(
                execution["execution_id"], leg_index
            )
            if progress["fully_filled"]:
                arbitrage_execution_store.set_leg_state(
                    execution["execution_id"], leg_index, "filled",
                    facts={"filled_before_cancel_confirmation": True},
                )
                arbitrage_execution_store.set_execution_state(
                    execution["execution_id"], "reconciling",
                    reason="order_filled_before_cancel",
                    current_leg=leg_index,
                )
                return {"advanced": True, "reason": "order_filled_before_cancel"}
            arbitrage_execution_store.set_leg_state(
                execution["execution_id"], leg_index, "paused",
                facts={
                    "cancel_error": "cancel_command_rejected",
                    "cancel_rejected_at": utc_now(),
                },
            )
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="remainder_cancel_rejected",
                current_leg=leg_index,
                details={"order_id": order_id},
            )
            return {"advanced": False, "reason": "remainder_cancel_rejected"}
        return {"advanced": False, "reason": "waiting_for_remainder_cancel"}

    if execution.get("state") != "order_open":
        return {"advanced": False, "reason": "order_not_open"}
    if leg.get("state") == "filled":
        return {"advanced": False, "reason": "order_fully_filled"}
    if leg.get("state") not in ("order_open", "partially_filled"):
        return {"advanced": False, "reason": "leg_not_fillable"}
    order_id = str(leg.get("order_id") or "").strip()
    if not order_id:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="active_order_id_missing",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "order_id_missing"}

    timeout_seconds = 5
    if isinstance(admin_settings, dict):
        timeout_seconds = admin_settings.get("server", {}).get(
            "arbitrage_no_transaction_timeout_seconds", timeout_seconds
        )
    try:
        timeout_seconds = min(300, max(1, int(timeout_seconds)))
    except (TypeError, ValueError):
        timeout_seconds = 5

    progress = arbitrage_execution_store.get_leg_fill_progress(
        execution["execution_id"], leg_index
    )
    if progress["fully_filled"]:
        return {"advanced": False, "reason": "order_fully_filled"}
    last_poll_at = progress.get("last_transactions_poll_at")
    if not last_poll_at:
        return {"advanced": False, "reason": "waiting_for_successful_transaction_poll"}
    try:
        last_poll_time = datetime.fromisoformat(
            str(last_poll_at).replace("Z", "+00:00")
        )
        poll_interval_ms = 500
        if isinstance(admin_settings, dict):
            poll_interval_ms = int(admin_settings.get("server", {}).get(
                "arbitrage_transaction_poll_interval_ms", 500
            ))
        poll_stale_after = max(1.5, min(5000, max(100, poll_interval_ms)) / 1000.0 * 0.75)
        poll_age = (datetime.now(timezone.utc) - last_poll_time).total_seconds()
    except (TypeError, ValueError, OverflowError):
        return {"advanced": False, "reason": "invalid_transaction_poll_timestamp"}
    if poll_age > poll_stale_after:
        return {
            "advanced": False,
            "reason": "waiting_for_successful_transaction_poll",
            "seconds_since_last_poll": max(0, poll_age),
        }

    activity_at = progress.get("activity_reference_at")
    if not activity_at:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="order_activity_reference_missing",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "order_activity_reference_missing"}
    try:
        activity_time = datetime.fromisoformat(str(activity_at).replace("Z", "+00:00"))
        elapsed = (datetime.now(timezone.utc) - activity_time).total_seconds()
    except (TypeError, ValueError):
        return {"advanced": False, "reason": "invalid_order_activity_reference"}
    if elapsed < timeout_seconds:
        return {
            "advanced": False,
            "reason": "waiting_for_new_transactions",
            "seconds_without_transactions": max(0, elapsed),
            "timeout_seconds": timeout_seconds,
        }

    # Before cancelling an order with no recent fills, require a successful
    # targeted BYNEX closed-order history query covering the whole chain.
    # The history category is authoritative even if transaction totals are
    # slightly below the requested amount due to exchange precision.
    poll_diagnostics = (leg.get("facts") or {}).get("arbitrage_poll_diagnostics") or {}
    history_checked_at = poll_diagnostics.get("history_checked_at")
    try:
        history_checked_time = (
            datetime.fromisoformat(str(history_checked_at).replace("Z", "+00:00"))
            if history_checked_at else None
        )
    except (TypeError, ValueError):
        history_checked_time = None
    if history_checked_time is None or history_checked_time < activity_time:
        return {
            "advanced": False,
            "reason": "waiting_for_order_history_confirmation",
            "seconds_without_transactions": max(0, elapsed),
            "timeout_seconds": timeout_seconds,
        }

    arbitrage_execution_store.set_leg_state(
        execution["execution_id"], leg_index, "cancel_requested",
        facts={
            "cancel_reason": "no_new_transactions_timeout",
            "no_new_transactions_seconds": elapsed,
            "no_new_transactions_timeout_seconds": timeout_seconds,
        },
    )
    arbitrage_execution_store.set_execution_state(
        execution["execution_id"], "cancelling_remainder",
        reason="no_new_transactions_timeout",
        current_leg=leg_index,
        details={"order_id": order_id, "seconds_without_transactions": elapsed},
    )
    try:
        cancel = request_order_close("Bynex", order_id, source="arbitrage")
    except Exception as error:
        return {
            "advanced": False,
            "reason": "remainder_cancel_enqueue_pending",
            "error": str(error)[:500],
        }
    return {
        "advanced": True,
        "reason": "remainder_cancel_queued",
        "order_id": order_id,
        "cancel_operation": cancel.get("operation") if isinstance(cancel, dict) else None,
    }


def advance_arbitrage_after_fill(order_books, arbitrage_settings):
    """Reconcile actual fills, reprice the remaining route, or finalize its result."""
    if arbitrage_execution_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    recoverable_reconciliation_pause = bool(
        execution
        and execution.get("state") == "paused"
        and execution.get("stop_reason") == "actual_fill_reconciliation_failed"
    )
    if not execution or (
        execution.get("state") not in ("order_open", "reconciling")
        and not recoverable_reconciliation_pause
    ):
        return {"advanced": False, "reason": "no_reconciled_fill_to_advance"}

    leg_index = int(execution.get("current_leg", 0))
    legs = execution.get("legs") or []
    leg = next((
        item for item in legs
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if leg is None or leg.get("state") not in ("filled", "partially_filled_cancelled"):
        return {"advanced": False, "reason": "current_leg_not_terminal"}

    facts = dict(leg.get("facts") or {})
    # Recompute idempotently until the next-leg plan or terminal result is
    # committed; this recovers a restart between flow facts and state advance.

    try:
        flow = arbitrage_execution_store.get_leg_actual_output(
            execution["execution_id"], leg_index
        )
        input_spent = Decimal(flow["input_spent"])
        net_output = Decimal(flow["net_output"])
        if input_spent <= 0 or net_output <= 0:
            raise ValueError("Фактический объём входа или выхода равен нулю")

        if leg_index == 0:
            available_input = Decimal(str(execution["start_amount"]))
            cost_basis = input_spent
        else:
            previous_facts = dict(legs[leg_index - 1].get("facts") or {})
            previous_basis = Decimal(str(previous_facts["cost_basis_start_currency"]))
            previous_output = Decimal(str(previous_facts["actual_net_output"]))
            if previous_output <= 0 or input_spent > previous_output:
                raise ValueError("Фактический расход не согласуется с предыдущим этапом")
            available_input = previous_output
            cost_basis = previous_basis * input_spent / previous_output
        if input_spent > available_input:
            raise ValueError("Фактический расход превышает доступный объём входа")
        residual_input_amount = max(
            Decimal("0"), available_input - input_spent
        )
        if cost_basis <= 0 or not cost_basis.is_finite():
            raise ValueError("Не удалось определить себестоимость фактически исполненной части")
    except Exception as error:
        # Keep the original pause event stable while the same persisted facts
        # remain unreconcilable; the main loop may safely retry this pure calculation.
        if not (
            execution.get("state") == "paused"
            and execution.get("stop_reason") == "actual_fill_reconciliation_failed"
        ):
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="actual_fill_reconciliation_failed",
                current_leg=leg_index,
                details={"error": str(error)[:500]},
            )
        return {"advanced": False, "reason": "actual_fill_reconciliation_failed"}

    arbitrage_execution_store.set_leg_state(
        execution["execution_id"], leg_index, leg["state"],
        facts={
            "actual_flow_reconciled": True,
            "available_input_amount": str(available_input),
            "actual_input_spent": str(input_spent),
            "unspent_input_amount": str(residual_input_amount),
            "unspent_input_currency": leg["input_currency"],
            "actual_net_output": str(net_output),
            "actual_gross_output": flow["gross_output"],
            "actual_fees": flow["fees"],
            "actual_fee_currency_inferences": flow.get("fee_currency_inferences", []),
            "cost_basis_start_currency": str(cost_basis),
            "actual_flow_reconciled_at": utc_now(),
        },
    )

    aggregated_fees = {}
    for completed_leg in legs[:leg_index + 1]:
        leg_fees = dict((completed_leg.get("facts") or {}).get("actual_fees") or {})
        if completed_leg is leg:
            leg_fees = flow["fees"]
        for currency, fee_amount in leg_fees.items():
            aggregated_fees[currency] = (
                Decimal(aggregated_fees.get(currency, "0")) + Decimal(str(fee_amount))
            )

    actual_legs = []
    for completed_leg in legs[:leg_index + 1]:
        stored_facts = dict(completed_leg.get("facts") or {})
        if completed_leg is leg:
            stored_facts.update({
                "available_input_amount": str(available_input),
                "actual_input_spent": str(input_spent),
                "unspent_input_amount": str(residual_input_amount),
                "unspent_input_currency": leg["input_currency"],
                "actual_net_output": str(net_output),
                "actual_gross_output": flow["gross_output"],
                "actual_fees": flow["fees"],
                "actual_fee_currency_inferences": flow.get("fee_currency_inferences", []),
                "cost_basis_start_currency": str(cost_basis),
            })
        actual_legs.append({
            "leg_index": completed_leg["leg_index"],
            "pair": completed_leg["pair"],
            "side": completed_leg["side"],
            "input_currency": completed_leg["input_currency"],
            "output_currency": completed_leg["output_currency"],
            "state": completed_leg["state"],
            "requested_amount": completed_leg["requested_amount"],
            "requested_price": completed_leg["requested_price"],
            "facts": stored_facts,
            "transactions": completed_leg.get("transactions", []),
        })

    residual_assets = {}
    for actual_leg in actual_legs:
        actual_facts = actual_leg.get("facts") or {}
        residual_currency = str(
            actual_facts.get("unspent_input_currency") or ""
        ).upper()
        try:
            residual_amount = Decimal(str(
                actual_facts.get("unspent_input_amount") or "0"
            ))
        except (InvalidOperation, ValueError, TypeError):
            residual_amount = Decimal("0")
        if residual_currency and residual_amount > 0:
            residual_assets[residual_currency] = (
                Decimal(residual_assets.get(residual_currency, "0"))
                + residual_amount
            )

    residual_assets_text = {
        currency: str(amount)
        for currency, amount in residual_assets.items()
    }
    start_currency = str(execution["start_currency"]).upper()
    if leg_index == len(legs) - 1:
        profit = net_output - cost_basis
        unspent_start_amount = residual_assets.get(
            start_currency, Decimal("0")
        )
        ending_start_balance = unspent_start_amount + net_output
        has_intermediate_residuals = any(
            currency != start_currency and amount > 0
            for currency, amount in residual_assets.items()
        )
        actual_result = {
            "profit_scope": (
                "completed_portion_only"
                if has_intermediate_residuals else "full_start_currency_cycle"
            ),
            "spent_start_amount": str(cost_basis),
            "final_start_currency_amount": str(net_output),
            "unspent_start_currency_amount": str(unspent_start_amount),
            "ending_start_currency_balance": str(ending_start_balance),
            "residual_assets": residual_assets_text,
            "profit": str(profit),
            "profit_currency": start_currency,
            "fees": {
                currency: str(amount)
                for currency, amount in aggregated_fees.items()
            },
            "legs": actual_legs,
            "completed_legs": leg_index + 1,
        }
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"], True, actual_result
        )
        return {
            "advanced": True, "reason": "execution_completed",
            "actual_result": actual_result,
        }

    remaining_steps = (
        (execution.get("route_snapshot") or {}).get("steps") or []
    )[leg_index + 1:]
    required_pairs = {
        str((step.get("edge") or {}).get("pair") or "").upper()
        for step in remaining_steps if isinstance(step, dict)
    }
    available_pairs = {
        str(item.get("pair") or "").upper()
        for item in (order_books or []) if isinstance(item, dict)
    }
    if not required_pairs.issubset(available_pairs):
        return {"advanced": False, "reason": "waiting_for_fresh_orderbooks"}

    try:
        fee_rate = float((arbitrage_settings or {}).get("fee", 0.1)) / 100.0
        recalculated = recalculate_arbitrage_remaining_route(
            remaining_steps,
            order_books,
            flow["output_currency"],
            net_output,
            fee_rate,
            end_currency=start_currency,
            reference_amount=cost_basis,
        )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="remaining_route_recalculation_failed",
            current_leg=leg_index,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "reason": "remaining_route_recalculation_failed"}

    if recalculated is None:
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"],
            False,
            {
                "completed_legs": leg_index + 1,
                "legs": actual_legs,
                "fees": {
                    currency: str(amount)
                    for currency, amount in aggregated_fees.items()
                },
                "residual_assets": residual_assets_text,
                "profit": None,
                "profit_currency": None,
                "reason": "remaining_route_unavailable",
            },
            stop_reason="remaining_route_unavailable",
        )
        return {"advanced": True, "reason": "remaining_route_unavailable"}

    gate_route = {
        "currency": start_currency,
        "profit": recalculated["profit"],
        "margin": recalculated["margin"],
    }
    if (
        not is_live_test_execution(execution)
        and (
            recalculated["profit"] is None
            or recalculated["profit"] <= 0
            or not arbitrage_route_meets_threshold(gate_route, arbitrage_settings or {})
        )
    ):
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"],
            False,
            {
                "completed_legs": leg_index + 1,
                "legs": actual_legs,
                "fees": {
                    currency: str(amount)
                    for currency, amount in aggregated_fees.items()
                },
                "residual_assets": residual_assets_text,
                "profit": None,
                "profit_currency": None,
                "reason": "market_not_profitable",
            },
            stop_reason="market_not_profitable",
        )
        return {"advanced": True, "reason": "market_not_profitable"}

    try:
        suffix_plan = build_arbitrage_execution_plan(recalculated)
        for offset, planned_leg in enumerate(suffix_plan["legs"], start=leg_index + 1):
            arbitrage_execution_store.update_pending_leg_plan(
                execution["execution_id"],
                offset,
                planned_leg["requested_amount"],
                planned_leg["requested_price"],
                facts={
                    "input_amount": planned_leg["input_amount"],
                    "amount_currency": planned_leg["amount_currency"],
                    "expected_output": planned_leg["expected_output"],
                    "expected_gross_output": planned_leg["expected_gross_output"],
                    "forecast_limit_price": planned_leg["requested_price"],
                    "latest_calculation": planned_leg["forecast_step"],
                    "balance_ready": False,
                    "balance_attempt": 0,
                    "balance_request_id": "",
                    "balance_cancel_order_id": "",
                },
            )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="remaining_leg_plan_update_failed",
            current_leg=leg_index,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "reason": "remaining_leg_plan_update_failed"}

    arbitrage_execution_store.set_execution_state(
        execution["execution_id"], "preparing_balance",
        reason="remaining_route_recalculated",
        current_leg=leg_index + 1,
        details={
            "actual_output_currency": flow["output_currency"],
            "actual_output_amount": str(net_output),
            "start_currency_cost_basis": str(cost_basis),
        },
    )
    return {
        "advanced": True,
        "reason": "next_leg_prepared",
        "next_leg": leg_index + 1,
        "actual_output_currency": flow["output_currency"],
        "actual_output_amount": str(net_output),
        "cost_basis_start_currency": str(cost_basis),
        "remaining_route": recalculated,
    }


def advance_arbitrage_placement(order_books=None, arbitrage_settings=None):
    """Revalidate the remaining route against fresh books before creating placement intent."""
    if arbitrage_execution_store is None or bridge_command_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("state") != "placing_order":
        return {"advanced": False, "reason": "not_placing_order"}

    leg_index = int(execution.get("current_leg", 0))
    leg = next((
        item for item in execution.get("legs", [])
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if leg is None:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="current_execution_leg_missing",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "current_execution_leg_missing"}

    facts = dict(leg.get("facts") or {})
    if facts.get("balance_ready") is not True:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="placement_without_confirmed_balance",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "placement_without_confirmed_balance"}

    request_id = str(leg.get("request_id") or "").strip()
    if order_books is not None and not request_id:
        validation = revalidate_arbitrage_placement_plan(
            execution, leg_index, order_books, arbitrage_settings or {}
        )
        if not validation.get("ready"):
            return validation
        execution = arbitrage_execution_store.get_execution(execution["execution_id"])
        leg = arbitrage_execution_store.get_leg(execution["execution_id"], leg_index)
        facts = dict(leg.get("facts") or {})
        request_id = str(leg.get("request_id") or "").strip()
    if not request_id:
        request_id = "arb-place-{}-{}".format(
            execution["execution_id"], leg_index
        )
        arbitrage_execution_store.record_placement_intent(
            execution["execution_id"], leg_index, request_id,
            leg["requested_amount"], leg["requested_price"],
        )
        leg = arbitrage_execution_store.get_leg(
            execution["execution_id"], leg_index
        )
        facts = dict(leg.get("facts") or {})

    command = bridge_command_store.get(request_id)
    if command is None:
        if facts.get("placement_enqueue_attempted") is True:
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="placement_command_missing_after_enqueue_attempt",
                current_leg=leg_index,
                details={"request_id": request_id},
            )
            return {"advanced": False, "reason": "placement_state_unknown"}
        arbitrage_execution_store.set_leg_state(
            execution["execution_id"], leg_index, leg["state"],
            facts={
                "placement_enqueue_attempted": True,
                "placement_enqueue_attempted_at": utc_now(),
            },
        )
        try:
            queued = request_order_placement(
                leg["pair"], leg["side"], leg["requested_price"],
                facts["input_amount"], request_id, source="server_trigger",
            )
        except Exception as error:
            # A missing Bridge record after this durable marker is ambiguous;
            # the next pass pauses instead of sending the placement again.
            return {
                "advanced": False,
                "reason": "placement_enqueue_pending_reconciliation",
                "error": str(error)[:500],
            }
        arbitrage_execution_store.attach_placement_result(
            execution["execution_id"], leg_index, request_id,
            command_state="queued",
        )
        return {
            "advanced": True,
            "reason": "placement_queued",
            "request_id": request_id,
            "command_id": queued.get("command_id"),
        }

    status = command.get("status")
    if status in ("queued", "sent", "received", "running"):
        arbitrage_execution_store.attach_placement_result(
            execution["execution_id"], leg_index, request_id,
            command_state="running" if status != "queued" else "queued",
        )
        return {"advanced": False, "reason": "waiting_for_placement_result"}

    result_status = (
        "succeeded" if status == "succeeded"
        else "failed" if status == "failed"
        else "uncertain"
    )
    reconcile_arbitrage_placement_result(
        request_id,
        result_status,
        result=command.get("result"),
        error=command.get("error"),
    )
    latest = arbitrage_execution_store.get_execution(execution["execution_id"])
    return {
        "advanced": True,
        "reason": "placement_result_reconciled",
        "execution_state": latest.get("state"),
        "order_id": (
            latest["legs"][leg_index].get("order_id")
            if latest.get("legs") else None
        ),
    }


def advance_arbitrage_balance_preparation():
    """Advance one durable balance-check/cancel step; never place an order here."""
    if arbitrage_execution_store is None or bridge_command_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}
    execution = arbitrage_execution_store.get_active_execution()
    if not execution or execution.get("state") != "preparing_balance":
        return {"advanced": False, "reason": "not_preparing_balance"}

    leg_index = int(execution.get("current_leg", 0))
    leg = next((
        item for item in execution.get("legs", [])
        if int(item.get("leg_index", -1)) == leg_index
    ), None)
    if leg is None:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="current_execution_leg_missing",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "current_execution_leg_missing"}

    facts = dict(leg.get("facts") or {})
    cancel_order_id = str(facts.get("balance_cancel_order_id") or "").strip()
    if cancel_order_id:
        operation = bridge_command_store.get_order_close_operation(
            "Bynex", cancel_order_id
        )
        if operation is None:
            try:
                request_order_close("Bynex", cancel_order_id, source="arbitrage")
            except Exception as error:
                arbitrage_execution_store.set_execution_state(
                    execution["execution_id"], "paused",
                    reason="balance_order_cancel_recovery_failed",
                    current_leg=leg_index,
                    details={"error": str(error)[:500]},
                )
                return {"advanced": False, "reason": "balance_order_cancel_recovery_failed"}
            return {"advanced": True, "reason": "balance_cancel_requeued"}

        state = operation.get("state")
        if state == "confirmed":
            cancelled_order = facts.get("balance_cancel_order")
            if isinstance(cancelled_order, dict):
                cancelled_orders = list(facts.get("balance_cancelled_orders") or [])
                cancelled_order = dict(cancelled_order)
                cancelled_order["confirmed_at"] = utc_now()
                if not any(
                    str(item.get("order_id")) == cancel_order_id
                    for item in cancelled_orders if isinstance(item, dict)
                ):
                    cancelled_orders.append(cancelled_order)
                arbitrage_execution_store.set_leg_state(
                    execution["execution_id"], leg_index, leg["state"],
                    facts={"balance_cancelled_orders": cancelled_orders},
                )
            try:
                attempt = int(facts.get("balance_attempt", 0)) + 1
            except (TypeError, ValueError):
                attempt = 1
            arbitrage_execution_store.set_leg_state(
                execution["execution_id"], leg_index, leg["state"],
                facts={
                    "balance_attempt": attempt,
                    "balance_request_id": "",
                    "balance_cancel_order_id": "",
                    "balance_cancel_confirmed_at": utc_now(),
                },
            )
            return {"advanced": True, "reason": "balance_cancel_confirmed"}
        if state == "rejected":
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="balance_order_cancel_rejected",
                current_leg=leg_index,
                details={"order_id": cancel_order_id},
            )
            return {"advanced": False, "reason": "balance_order_cancel_rejected"}
        return {"advanced": False, "reason": "waiting_for_balance_order_cancel"}

    pair = str(leg.get("pair") or "").upper().strip()
    try:
        base, quote = pair.split("-", 1)
        input_amount = Decimal(str(facts.get("input_amount")))
    except (ValueError, InvalidOperation, TypeError):
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="invalid_balance_precheck_parameters",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "invalid_balance_precheck_parameters"}
    input_currency = str(leg.get("input_currency") or "").upper().strip()
    if (
        input_currency not in (base, quote)
        or not input_amount.is_finite() or input_amount <= 0
    ):
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="invalid_balance_precheck_parameters",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "invalid_balance_precheck_parameters"}

    try:
        attempt = int(facts.get("balance_attempt", 0))
    except (TypeError, ValueError):
        attempt = 0
    request_id = str(facts.get("balance_request_id") or "").strip()
    if not request_id:
        request_id = "arb-bal-{}-{}-{}".format(
            execution["execution_id"], leg_index, attempt
        )
        arbitrage_execution_store.set_leg_state(
            execution["execution_id"], leg_index, leg["state"],
            facts={
                "balance_attempt": attempt,
                "balance_request_id": request_id,
                "balance_request_created_at": utc_now(),
            },
        )
        facts["balance_request_id"] = request_id

    command = bridge_command_store.get(request_id)
    if command is None:
        try:
            request_order_balance(
                pair, source="arbitrage", request_id=request_id
            )
        except Exception as error:
            arbitrage_execution_store.set_execution_state(
                execution["execution_id"], "paused",
                reason="balance_check_request_failed",
                current_leg=leg_index,
                details={"error": str(error)[:500]},
            )
            return {"advanced": False, "reason": "balance_check_request_failed"}
        return {"advanced": True, "reason": "balance_check_queued"}

    if command.get("status") in ("queued", "sent", "received", "running"):
        return {"advanced": False, "reason": "waiting_for_balance_check"}
    if command.get("status") != "succeeded":
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_failed",
            current_leg=leg_index,
            details={
                "command_status": command.get("status"),
                "error": command.get("error"),
            },
        )
        return {"advanced": False, "reason": "balance_check_failed"}

    result = command.get("result")
    balance_data = None
    if isinstance(result, dict):
        # BridgeCommandStore persists the command payload directly. Accept
        # both that wire shape and the older {ok: true, result: {...}} envelope.
        if result.get("ok") is True and isinstance(result.get("result"), dict):
            balance_data = result["result"]
        elif "available_base" in result and "available_quote" in result:
            balance_data = result
    if not isinstance(balance_data, dict):
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_result_incomplete",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "balance_check_result_incomplete"}

    available_key = "available_base" if input_currency == base else "available_quote"
    try:
        available = Decimal(str(balance_data[available_key]))
    except (KeyError, InvalidOperation, TypeError, ValueError):
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_result_invalid",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "balance_check_result_invalid"}
    if not available.is_finite() or available < 0:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_check_result_invalid",
            current_leg=leg_index,
        )
        return {"advanced": False, "reason": "balance_check_result_invalid"}

    if available >= input_amount:
        arbitrage_execution_store.set_leg_state(
            execution["execution_id"], leg_index, leg["state"],
            facts={
                "balance_ready": True,
                "available_balance": str(available),
                "balance_currency": input_currency,
                "balance_confirmed_at": utc_now(),
            },
        )
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "placing_order",
            reason="balance_sufficient",
            current_leg=leg_index,
        )
        return {"advanced": True, "reason": "balance_sufficient"}

    with lock:
        if not orders_state.get("initialized"):
            return {"advanced": False, "reason": "waiting_for_open_orders_snapshot"}
        open_orders = [dict(item) for item in orders_state["open"].values()]
    selection = select_arbitrage_orders_to_cancel(
        open_orders, input_currency, available, input_amount
    )
    if not selection["orders"]:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="insufficient_balance_after_order_cancellations",
            current_leg=leg_index,
            details={
                "currency": input_currency,
                "required": str(input_amount),
                "available": str(available),
                "shortfall": selection["remaining_shortfall"],
            },
        )
        return {"advanced": False, "reason": "insufficient_balance"}

    candidate = selection["orders"][0]
    cancel_order_id = candidate["order_id"]
    arbitrage_execution_store.set_leg_state(
        execution["execution_id"], leg_index, leg["state"],
        facts={
            "balance_cancel_order_id": cancel_order_id,
            "balance_cancel_requested_at": utc_now(),
            "balance_cancel_estimated_release": candidate["estimated_release"],
            "balance_cancel_order": {
                "order_id": cancel_order_id,
                "pair": candidate["pair"],
                "side": candidate["side"],
                "remaining_amount": candidate["remaining_amount"],
            },
        },
    )
    try:
        cancel = request_order_close(
            "Bynex", cancel_order_id, source="arbitrage"
        )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="balance_order_cancel_request_failed",
            current_leg=leg_index,
            details={"order_id": cancel_order_id, "error": str(error)[:500]},
        )
        return {"advanced": False, "reason": "balance_order_cancel_request_failed"}
    return {
        "advanced": True,
        "reason": "balance_order_cancel_queued",
        "order_id": cancel_order_id,
        "cancel_operation": cancel.get("operation") if isinstance(cancel, dict) else None,
    }


def recalculate_arbitrage_remaining_route(remaining_steps, order_books,
                                           start_currency, start_amount, fee,
                                           end_currency=None, reference_amount=None):
    """Reprice a persisted route suffix using fresh books and actual available input."""
    if not isinstance(remaining_steps, list) or not remaining_steps:
        return None
    currency = str(start_currency or "").upper().strip()
    try:
        amount = float(start_amount)
        fee_rate = float(fee)
    except (TypeError, ValueError):
        return None
    if (
        not currency or not math.isfinite(amount) or amount <= 0
        or not math.isfinite(fee_rate) or fee_rate < 0 or fee_rate >= 1
    ):
        return None

    expected_end_currency = str(
        end_currency or (remaining_steps[-1].get("edge") or {}).get("to") or ""
    ).upper().strip()
    if not expected_end_currency:
        return None
    edges = build_arbitrage_edges(order_books, fee_rate)
    recalculated_steps = []
    for original in remaining_steps:
        original_edge = original.get("edge") if isinstance(original, dict) else None
        if not isinstance(original_edge, dict):
            return None
        target = str(original_edge.get("to") or "").upper().strip()
        pair = str(original_edge.get("pair") or "").upper().strip()
        side = str(original_edge.get("side") or "").lower().strip()
        edge = next((
            candidate for candidate in edges
            if candidate["from"] == currency
            and candidate["to"] == target
            and candidate["pair"] == pair
            and candidate["side"] == side
        ), None)
        if edge is None:
            return None
        result = execute_arbitrage_edge(edge, amount)
        if result is None:
            return None
        recalculated_steps.append({
            "edge": {
                "from": edge["from"],
                "to": edge["to"],
                "pair": edge["pair"],
                "direction": edge["direction"],
                "side": edge["side"],
            },
            "in": result["input"],
            "out": result["output"],
            "price": result["average_price"],
            "gross_output": result["gross_output"],
            "fee_amount": result["fee_amount"],
            "fee_currency": result["fee_currency"],
            "levels_used": result["levels_used"],
        })
        currency = target
        amount = result["output"]

    if currency != expected_end_currency:
        return None
    profit = None
    margin = None
    if reference_amount is not None:
        try:
            reference = float(reference_amount)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(reference) or reference <= 0:
            return None
        profit = amount - reference
        margin = (amount / reference - 1) * 100
    return {
        "start_currency": str(start_currency).upper().strip(),
        "end_currency": currency,
        "start_amount": float(start_amount),
        "final_amount": amount,
        "profit": profit,
        "margin": margin,
        "steps": recalculated_steps,
    }


def build_arbitrage_partial_execution_result(execution, completed_count, reason):
    """Summarize completed legs without calculating profit for an interrupted chain."""
    actual_legs = []
    aggregated_fees = {}
    residual_assets = {}
    for completed_leg in (execution.get("legs") or [])[:int(completed_count)]:
        facts = dict(completed_leg.get("facts") or {})
        for currency, fee_amount in (facts.get("actual_fees") or {}).items():
            aggregated_fees[currency] = (
                Decimal(aggregated_fees.get(currency, "0"))
                + Decimal(str(fee_amount))
            )
        residual_currency = str(
            facts.get("unspent_input_currency") or ""
        ).upper()
        residual_amount = decimal_value(facts.get("unspent_input_amount"))
        if residual_currency and residual_amount > 0:
            residual_assets[residual_currency] = (
                Decimal(residual_assets.get(residual_currency, "0"))
                + residual_amount
            )
        actual_legs.append({
            "leg_index": completed_leg.get("leg_index"),
            "pair": completed_leg.get("pair"),
            "side": completed_leg.get("side"),
            "input_currency": completed_leg.get("input_currency"),
            "output_currency": completed_leg.get("output_currency"),
            "state": completed_leg.get("state"),
            "requested_amount": completed_leg.get("requested_amount"),
            "requested_price": completed_leg.get("requested_price"),
            "facts": facts,
            "transactions": completed_leg.get("transactions", []),
        })
    return {
        "completed_legs": len(actual_legs),
        "legs": actual_legs,
        "fees": {currency: str(amount) for currency, amount in aggregated_fees.items()},
        "residual_assets": {currency: str(amount) for currency, amount in residual_assets.items()},
        "profit": None,
        "profit_currency": None,
        "reason": reason,
    }


def revalidate_arbitrage_placement_plan(execution, leg_index, order_books,
                                        arbitrage_settings):
    """Reprice the full remaining suffix immediately before a new placement."""
    route_steps = (
        (execution.get("route_snapshot") or {}).get("steps") or []
    )[int(leg_index):]
    required_pairs = {
        str((step.get("edge") or {}).get("pair") or "").upper()
        for step in route_steps if isinstance(step, dict)
    }
    available_pairs = {
        str(item.get("pair") or "").upper()
        for item in (order_books or []) if isinstance(item, dict)
    }
    if not required_pairs or not required_pairs.issubset(available_pairs):
        return {"advanced": False, "ready": False, "reason": "waiting_for_fresh_orderbooks"}

    legs = execution.get("legs") or []
    if int(leg_index) == 0:
        input_currency = str(execution.get("start_currency") or "").upper()
        input_amount = Decimal(str(execution.get("start_amount")))
        cost_basis = input_amount
    else:
        previous_leg = legs[int(leg_index) - 1]
        previous_facts = dict(previous_leg.get("facts") or {})
        try:
            input_currency = str(previous_leg["output_currency"]).upper()
            input_amount = Decimal(str(previous_facts["actual_net_output"]))
            cost_basis = Decimal(str(previous_facts["cost_basis_start_currency"]))
        except (KeyError, InvalidOperation, TypeError, ValueError):
            return {"advanced": False, "ready": False, "reason": "placement_cost_basis_unavailable"}

    start_currency = str(execution.get("start_currency") or "").upper()
    try:
        fee_rate = float((arbitrage_settings or {}).get("fee", 0.1)) / 100.0
        recalculated = recalculate_arbitrage_remaining_route(
            route_steps,
            order_books,
            input_currency,
            input_amount,
            fee_rate,
            end_currency=start_currency,
            reference_amount=cost_basis,
        )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="placement_market_revalidation_failed",
            current_leg=leg_index,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "ready": False, "reason": "placement_market_revalidation_failed"}

    if recalculated is None:
        reason = "remaining_route_unavailable"
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"], False,
            build_arbitrage_partial_execution_result(execution, leg_index, reason),
            stop_reason=reason,
        )
        return {"advanced": True, "ready": False, "reason": reason}

    gate_route = {
        "currency": start_currency,
        "profit": recalculated.get("profit"),
        "margin": recalculated.get("margin"),
    }
    if (
        not is_live_test_execution(execution)
        and (
            recalculated.get("profit") is None
            or recalculated["profit"] <= 0
            or not arbitrage_route_meets_threshold(gate_route, arbitrage_settings or {})
        )
    ):
        reason = "market_not_profitable"
        arbitrage_execution_store.finalize_execution(
            execution["execution_id"], False,
            build_arbitrage_partial_execution_result(execution, leg_index, reason),
            stop_reason=reason,
        )
        return {"advanced": True, "ready": False, "reason": reason}

    try:
        suffix_plan = build_arbitrage_execution_plan(recalculated)
        if len(suffix_plan["legs"]) != len(route_steps):
            raise ValueError("Число этапов пересчитанного маршрута изменилось")
        current_balance_ready = False
        for offset, planned_leg in enumerate(suffix_plan["legs"], start=int(leg_index)):
            old_leg = arbitrage_execution_store.get_leg(
                execution["execution_id"], offset
            )
            old_facts = dict(old_leg.get("facts") or {})
            try:
                old_input_amount = Decimal(str(old_facts.get("input_amount")))
                new_input_amount = Decimal(str(planned_leg["input_amount"]))
            except (InvalidOperation, TypeError, ValueError):
                old_input_amount = Decimal("-1")
                new_input_amount = Decimal(str(planned_leg["input_amount"]))
            same_input = old_input_amount == new_input_amount
            keep_balance = (
                offset == int(leg_index)
                and old_facts.get("balance_ready") is True
                and same_input
            )
            if offset == int(leg_index):
                current_balance_ready = keep_balance
            try:
                old_attempt = int(old_facts.get("balance_attempt", 0))
            except (TypeError, ValueError):
                old_attempt = 0
            new_facts = {
                "input_amount": planned_leg["input_amount"],
                "amount_currency": planned_leg["amount_currency"],
                "expected_output": planned_leg["expected_output"],
                "expected_gross_output": planned_leg["expected_gross_output"],
                "forecast_limit_price": planned_leg["requested_price"],
                    "latest_calculation": planned_leg["forecast_step"],
                "balance_ready": keep_balance,
                "balance_attempt": old_attempt if keep_balance else (
                    old_attempt + 1 if offset == int(leg_index) else 0
                ),
                "balance_request_id": (
                    old_facts.get("balance_request_id", "") if keep_balance else ""
                ),
                "balance_cancel_order_id": "",
            }
            if offset == int(leg_index):
                current_book = next(
                    item["book"] for item in order_books
                    if str(item.get("pair") or "").upper() == planned_leg["pair"]
                )
                new_facts.update({
                    "placement_market_snapshot_at": utc_now(),
                    "placement_market_best_bid": str(max(
                        float(item["price"]) for item in current_book["bids"]
                    )),
                    "placement_market_best_ask": str(min(
                        float(item["price"]) for item in current_book["asks"]
                    )),
                    "placement_market_revalidated_at": utc_now(),
                    "placement_market_profit": str(recalculated["profit"]),
                    "placement_market_margin": str(recalculated["margin"]),
                })
            arbitrage_execution_store.update_pending_leg_plan(
                execution["execution_id"], offset,
                planned_leg["requested_amount"], planned_leg["requested_price"],
                facts=new_facts,
            )
    except Exception as error:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "paused",
            reason="placement_market_plan_update_failed",
            current_leg=leg_index,
            details={"error": str(error)[:500]},
        )
        return {"advanced": False, "ready": False, "reason": "placement_market_plan_update_failed"}

    if not current_balance_ready:
        arbitrage_execution_store.set_execution_state(
            execution["execution_id"], "preparing_balance",
            reason="placement_market_repriced_balance_recheck",
            current_leg=leg_index,
        )
        return {
            "advanced": True,
            "ready": False,
            "reason": "placement_market_repriced_balance_recheck",
        }
    return {"advanced": False, "ready": True, "reason": "placement_market_revalidated"}


def calculate_arbitrage_routes(order_books, assets, fee, min_margin):
    """Единая функция расчёта для ручного и автоматического арбитража."""
    if len(order_books) < 3:
        return []
    edges = build_arbitrage_edges(order_books, fee)
    routes = []
    for asset in assets:
        routes.extend(find_arbitrage(
            edges, asset["currency"], float(asset["amount"]), min_margin
        ))
    routes.sort(key=lambda route: route["margin"], reverse=True)
    return routes


def arbitrage_route_meets_threshold(route, arb):
    """Apply the same margin/profit gate to arbitrage signals and execution."""
    if not isinstance(route, dict) or not isinstance(arb, dict):
        return False
    currency = str(route.get("currency") or "").upper().strip()
    try:
        margin = float(route.get("margin"))
        profit = float(route.get("profit"))
        min_margin = float(arb.get("min_margin", 0.3))
        min_profit = float((arb.get("min_profit_by_currency") or {}).get(currency, 0))
    except (TypeError, ValueError):
        return False
    if not all(math.isfinite(value) for value in (margin, profit, min_margin, min_profit)):
        return False
    margin_ok = margin >= min_margin
    profit_ok = profit >= min_profit
    return (
        margin_ok and profit_ok
        if arb.get("threshold_logic", "and") == "and"
        else margin_ok or profit_ok
    )


def run_server_arbitrage(current_config, order_books=None):
    arb = current_config.get("arbitrage") or {}
    if not (arb.get("enabled") or arb.get("auto_execution_enabled")):
        return []

    if order_books is None:
        pairs = sorted({card["pair"] for card in current_config.get("cards", [])})
        order_books = []
        for pair in pairs:
            try:
                bids, asks, _fetched = refresh_orderbook(pair, max_age_seconds=0)
                if bids and asks:
                    order_books.append({
                        "pair": pair,
                        "book": {"bids": bids, "asks": asks},
                    })
            except Exception as error:
                print("ARBITRAGE: ошибка стакана {} ({})".format(
                    pair, type(error).__name__
                ))

    return calculate_arbitrage_routes(
        order_books,
        resolve_starting_assets(arb),
        float(arb.get("fee", 0.1)) / 100.0,
        float(arb.get("min_margin", 0.3)),
    )


def format_arbitrage_message(route, currency=None, amount=None):
    currency = route.get("currency", currency or "USDT")
    amount = route.get("amount", amount if amount is not None else 100)
    lines = [
        "BYNEX — арбитраж",
        "Маржа: +{:.4f}%".format(route["margin"]),
        "Прибыль: +{:.6g} {}".format(route["profit"], currency),
        "Сумма: {} {}".format(amount, currency),
    ]
    path = [currency] + [s["edge"]["to"] for s in route["steps"]]
    lines.append(" → ".join(path))
    lines.append("")
    for i, step in enumerate(route["steps"], 1):
        lines.append(
            "{}. {} — {} @ {:.10g} ({:.6g} → {:.6g})".format(
                i, step["edge"]["pair"], step["edge"]["direction"],
                step["price"], step["in"], step["out"],
            )
        )
    return "\n".join(lines)



def refresh_arbitrage_execution_orderbooks(execution, interval_seconds,
                                             start_leg_index=None,
                                             transaction_poll_interval_seconds=0.5):
    """Refresh only the active route suffix; force-refresh the leg about to be placed."""
    if not isinstance(execution, dict):
        return []
    try:
        current_leg = int(execution.get("current_leg", 0))
    except (TypeError, ValueError):
        current_leg = 0
    state = str(execution.get("state") or "")
    legs = execution.get("legs") or []
    current = next((
        item for item in legs
        if int(item.get("leg_index", -1)) == current_leg
    ), None)
    force_pairs = set()
    if start_leg_index is None:
        if state == "placing_order":
            if current and not current.get("request_id") and not (
                (current.get("facts") or {}).get("placement_enqueue_attempted") is True
            ):
                start_leg_index = current_leg
                force_pairs.add(str(current.get("pair") or "").upper())
            else:
                return []
        elif state == "resume_requested":
            start_leg_index = current_leg
        elif state == "reconciling" or (
            state == "paused"
            and execution.get("stop_reason") == "actual_fill_reconciliation_failed"
        ):
            start_leg_index = current_leg + 1
        else:
            return []

    route_steps = ((execution.get("route_snapshot") or {}).get("steps") or [])
    pairs = []
    for step in route_steps[int(start_leg_index):]:
        edge = step.get("edge") if isinstance(step, dict) else None
        pair = str((edge or {}).get("pair") or "").upper().strip()
        if pair and pair not in pairs:
            pairs.append(pair)
    if not pairs and current and int(start_leg_index) == current_leg:
        pair = str(current.get("pair") or "").upper().strip()
        if pair:
            pairs.append(pair)

    try:
        configured_interval = max(0.0, float(interval_seconds))
    except (TypeError, ValueError):
        configured_interval = 1.0
    try:
        transaction_poll_interval = max(
            0.1, float(transaction_poll_interval_seconds)
        )
    except (TypeError, ValueError):
        transaction_poll_interval = 0.5
    # Execution market data must be at least as fresh as the faster of the
    # regular monitor and transaction polling cadences.
    freshness = min(configured_interval, transaction_poll_interval)
    books = []
    for pair in pairs:
        started = time.perf_counter()
        try:
            bids, asks, fetched = refresh_orderbook(
                pair,
                max_age_seconds=0 if pair in force_pairs else freshness,
            )
            if fetched:
                record_orderbook_result(pair, True)
            books.append({"pair": pair, "book": {"bids": bids, "asks": asks}})
        except Exception as error:
            record_backend_orderbook_diagnostic(
                pair, error, time.perf_counter() - started
            )
            record_orderbook_result(pair, False, error)
            print("ARBITRAGE AUTO: не удалось обновить {} ({}).".format(
                pair, type(error).__name__
            ))
    return books


def signal_arbitrage_execution_progress(result):
    if not isinstance(result, dict) or not result.get("advanced"):
        return
    if (
        arbitrage_execution_store is not None
        and arbitrage_execution_store.get_active_execution() is None
    ):
        # Let the regular monitor dispatch terminal notifications promptly.
        wake_event.set()
    else:
        arbitrage_execution_wake_event.set()


def advance_active_arbitrage_execution(arbitrage_settings, interval_seconds,
                                       transaction_poll_interval_seconds=0.5):
    """Advance one execution; never hold the state lock while fetching market data."""
    if arbitrage_execution_store is None:
        return {"advanced": False, "reason": "execution_storage_unavailable"}

    execution = arbitrage_execution_store.get_active_execution()
    if not execution:
        return {"advanced": False, "reason": "no_active_execution"}
    execution_id = execution["execution_id"]
    state = execution.get("state")
    current_leg_index = int(execution.get("current_leg", 0))
    books = []

    # An open order needs no book refresh unless the inactivity check confirms
    # that the leg is terminal. The timeout check itself is serialized.
    if state == "order_open" and execution.get("stop_reason") != "user_cancel_requested":
        with arbitrage_execution_lock:
            latest = arbitrage_execution_store.get_active_execution()
            if (
                not latest
                or latest.get("execution_id") != execution_id
                or latest.get("state") != state
                or int(latest.get("current_leg", 0)) != current_leg_index
            ):
                return {"advanced": False, "reason": "execution_changed_during_check"}
            result = advance_arbitrage_inactivity_timeout()
            if result.get("reason") != "order_fully_filled":
                signal_arbitrage_execution_progress(result)
                return result

        books = refresh_arbitrage_execution_orderbooks(
            execution, interval_seconds,
            start_leg_index=current_leg_index + 1,
            transaction_poll_interval_seconds=transaction_poll_interval_seconds,
        )
        with arbitrage_execution_lock:
            latest = arbitrage_execution_store.get_active_execution()
            if (
                not latest
                or latest.get("execution_id") != execution_id
                or int(latest.get("current_leg", 0)) != current_leg_index
                or latest.get("state") not in ("order_open", "reconciling")
                or latest.get("stop_reason") != execution.get("stop_reason")
            ):
                return {"advanced": False, "reason": "execution_changed_during_market_refresh"}
            result = advance_arbitrage_after_fill(books, arbitrage_settings)
            signal_arbitrage_execution_progress(result)
            return result

    # Market I/O is deliberately outside arbitrage_execution_lock. Bridge and
    # transaction callbacks must be able to persist their results immediately.
    if state in ("placing_order", "resume_requested", "reconciling") or (
        state == "paused"
        and execution.get("stop_reason") == "actual_fill_reconciliation_failed"
    ):
        books = refresh_arbitrage_execution_orderbooks(
            execution, interval_seconds,
            transaction_poll_interval_seconds=transaction_poll_interval_seconds,
        )

    with arbitrage_execution_lock:
        latest = arbitrage_execution_store.get_active_execution()
        if (
            not latest
            or latest.get("execution_id") != execution_id
            or latest.get("state") != state
            or int(latest.get("current_leg", 0)) != current_leg_index
            or latest.get("stop_reason") != execution.get("stop_reason")
        ):
            return {"advanced": False, "reason": "execution_changed_during_market_refresh"}

        result = {"advanced": False, "reason": "state_not_actionable"}
        if latest.get("stop_reason") == "user_cancel_requested":
            result = advance_arbitrage_cancellation()
        elif state == "created":
            result = advance_arbitrage_plan_persistence()
        elif state == "resume_requested":
            result = advance_arbitrage_resume(books, arbitrage_settings)
        elif state == "preparing_balance":
            result = advance_arbitrage_balance_preparation()
        elif state == "placing_order":
            current_leg = next((
                item for item in latest.get("legs", [])
                if int(item.get("leg_index", -1)) == current_leg_index
            ), None)
            current_pair = str((current_leg or {}).get("pair") or "").upper()
            placement_attempted = bool(
                current_leg
                and (
                    current_leg.get("request_id")
                    or (current_leg.get("facts") or {}).get("placement_enqueue_attempted") is True
                )
            )
            if not any(item["pair"] == current_pair for item in books) and not placement_attempted:
                result = {"advanced": False, "reason": "waiting_for_fresh_target_orderbook"}
            else:
                result = advance_arbitrage_placement(
                    books if books else None, arbitrage_settings
                )
        elif (
            state == "cancelling_remainder"
            and latest.get("stop_reason") == "no_new_transactions_timeout"
        ):
            result = advance_arbitrage_inactivity_timeout()
        elif state == "reconciling":
            result = advance_arbitrage_after_fill(books, arbitrage_settings)
        elif (
            state == "paused"
            and latest.get("stop_reason") == "actual_fill_reconciliation_failed"
        ):
            result = advance_arbitrage_after_fill(books, arbitrage_settings)

        signal_arbitrage_execution_progress(result)
        return result


def arbitrage_execution_loop():
    """Event-driven execution controller; it never runs the full market monitor."""
    poll_ms = 500
    settings_checked_at = 0.0
    while not stop_event.is_set():
        execution = (
            arbitrage_execution_store.get_active_execution()
            if arbitrage_execution_store is not None else None
        )
        if execution is None:
            arbitrage_execution_wake_event.wait(1.0)
            arbitrage_execution_wake_event.clear()
            continue

        now = time.monotonic()
        if now - settings_checked_at >= 5.0:
            try:
                server_settings = get_server_settings()
                poll_ms = int(server_settings.get(
                    "arbitrage_transaction_poll_interval_ms", 500
                ))
            except (TypeError, ValueError, AttributeError):
                poll_ms = 500
            poll_ms = min(5000, max(100, poll_ms))
            settings_checked_at = now

        arbitrage_execution_wake_event.wait(poll_ms / 1000.0)
        arbitrage_execution_wake_event.clear()
        if stop_event.is_set():
            break

        try:
            with lock:
                current_config = json.loads(json.dumps(config))
            arb = current_config.get("arbitrage") or {}
            advance_active_arbitrage_execution(
                arb,
                int(current_config.get("interval", 2)),
                poll_ms / 1000.0,
            )
        except Exception as execution_error:
            print(
                "ARBITRAGE AUTO: ошибка событийного контроллера ({}).".format(
                    type(execution_error).__name__
                )
            )


def monitor_loop():
    print("MONITOR: фоновый поток запущен.")
    update_metrics(thread_started=True)

    while not stop_event.is_set():
        # Сбрасываем событие до чтения конфигурации: изменения во время цикла
        # останутся установленными и разбудят поток после завершения цикла.
        wake_event.clear()
        cycle_started = time.perf_counter()
        stage_started = time.perf_counter()

        try:
            with lock:
                current_config = json.loads(json.dumps(config))
            record_timing("config_snapshot", time.perf_counter() - stage_started)

            price_monitor_enabled = bool(current_config["auto_enabled"])
            arb = current_config.get("arbitrage") or {}
            auto_execution_enabled = bool(arb.get("auto_execution_enabled"))
            arbitrage_enabled = bool(arb.get("enabled") or auto_execution_enabled)
            cards = current_config["cards"]
            active_execution = (
                arbitrage_execution_store.get_active_execution()
                if arbitrage_execution_store is not None else None
            )
            execution_active = active_execution is not None

            configured_controllers = sum(
                1
                for card in cards
                for side in ("bid", "ask")
                if str((card.get(side) or {}).get("value", "")).strip()
            )
            pair_set = {
                card["pair"] for card in cards
            } if (price_monitor_enabled or arbitrage_enabled) else set()
            if active_execution and (price_monitor_enabled or arbitrage_enabled):
                route_steps = (
                    active_execution.get("route_snapshot") or {}
                ).get("steps") or []
                for step in route_steps:
                    edge = step.get("edge") if isinstance(step, dict) else None
                    pair = str((edge or {}).get("pair") or "").upper().strip()
                    if pair:
                        pair_set.add(pair)
            pairs = sorted(pair_set)

            update_metrics(
                last_cycle_started_at=utc_now(),
                active_pairs=len(pairs),
                active_controllers=(
                    configured_controllers if price_monitor_enabled else 0
                ),
            )

            # Оба серверных режима независимы: автоарбитраж может работать,
            # даже если обычный авто-мониторинг BID/ASK выключен.
            if not price_monitor_enabled and not arbitrage_enabled and not execution_active:
                update_metrics(
                    last_cycle_completed_at=utc_now(),
                    last_cycle_duration_seconds=round(time.perf_counter() - cycle_started, 3),
                )
                try:
                    dispatch_arbitrage_execution_notifications()
                except Exception:
                    pass
                wake_event.wait(1)
                continue

            order_books = []
            prices = {}

            # Получаем каждый уникальный стакан один раз. Эти же данные
            # используются и для BID/ASK, и для автоарбитража.
            stage_started = time.perf_counter()
            for pair in pairs:
                if stop_event.is_set():
                    break
                pair_started = time.perf_counter()
                try:
                    bids, asks, fetched = refresh_orderbook(
                        pair, max_age_seconds=0
                    )
                    if not bids or not asks:
                        raise ValueError("Стакан пуст")

                    book = {"bids": bids, "asks": asks}
                    order_books.append({"pair": pair, "book": book})

                    if price_monitor_enabled:
                        bid_prices = [float(item["price"]) for item in bids]
                        ask_prices = [float(item["price"]) for item in asks]
                        best_bid = max(bid_prices)
                        best_ask = min(ask_prices)
                        if best_bid <= 0 or best_ask <= 0:
                            raise ValueError("Некорректная цена в стакане")
                        prices[pair] = (best_bid, best_ask)

                    record_orderbook_result(pair, True)
                except Exception as error:
                    record_backend_orderbook_diagnostic(
                        pair, error, time.perf_counter() - pair_started
                    )
                    record_orderbook_result(pair, False, error)
                    print("MONITOR: ошибка получения {} ({})".format(
                        pair, type(error).__name__
                    ))
            record_timing("orderbook_stage_total", time.perf_counter() - stage_started)

            notifications = []

            if price_monitor_enabled:
                stage_started = time.perf_counter()
                with lock:
                    # Не применяем цены, если настройки успели измениться
                    # во время получения стаканов.
                    if current_config["revision"] != config["revision"]:
                        update_metrics(
                            last_cycle_completed_at=utc_now(),
                            last_cycle_duration_seconds=round(
                                time.perf_counter() - cycle_started, 3
                            ),
                        )
                        continue

                    active_keys = {
                        card["id"] + ":" + side
                        for card in cards for side in ("bid", "ask")
                    }
                    for stale_key in list(fired_state):
                        if stale_key not in active_keys:
                            fired_state.pop(stale_key, None)
                            status_state.pop(stale_key, None)

                    for card in cards:
                        pair = card["pair"]
                        if pair not in prices:
                            continue
                        bid_price, ask_price = prices[pair]

                        for side, current_price in (
                            ("bid", bid_price), ("ask", ask_price)
                        ):
                            control = card[side]
                            raw_target = control["value"]
                            key = card["id"] + ":" + side
                            signature = "|".join((
                                pair, raw_target, control["mode"]
                            ))

                            if not raw_target:
                                fired_state.pop(key, None)
                                status_state[key] = {
                                    "fired": False, "message": "Не задано"
                                }
                                continue

                            target = float(raw_target.replace(",", "."))
                            previous = fired_state.get(key)
                            if previous != signature:
                                fired_state.pop(key, None)

                            condition = control_condition(
                                side, control["mode"], current_price, target
                            )
                            if condition and key not in fired_state:
                                fired_state[key] = signature
                                side_name = side.upper()
                                mode_name = (
                                    "Контроль ордера"
                                    if control["mode"] == "order"
                                    else "Контроль порога"
                                )
                                message = (
                                    "BYNEX Monitor — сигнал " + side_name + "\n"
                                    "Пара: " + pair + "\n"
                                    + mode_name + "\n"
                                    "Контрольная цена: " + raw_target + "\n"
                                    "Текущая цена: " + format(current_price, ".10g")
                                )
                                notifications.append(message)
                                status_state[key] = {
                                    "fired": True,
                                    "message": "Сигнал! Условие выполнено",
                                    "price": current_price,
                                }
                            elif key in fired_state:
                                status_state[key] = {
                                    "fired": True,
                                    "message": "Сигнал! Условие выполнено",
                                    "price": current_price,
                                }
                            else:
                                status_state[key] = {
                                    "fired": False,
                                    "message": "Контроль активен",
                                    "price": current_price,
                                }

                    state_write_started = time.perf_counter()
                    atomic_write_json(STATE_FILE, fired_state)
                    record_timing("state_file_write", time.perf_counter() - state_write_started)
                record_timing("controller_processing", time.perf_counter() - stage_started)

            if notifications and telegram_notification_enabled("price_control"):
                telegram_started = time.perf_counter()
                for message in notifications:
                    send_telegram_message(message)
                record_timing("telegram_notifications", time.perf_counter() - telegram_started)

            if arbitrage_enabled:
                arbitrage_started = time.perf_counter()
                routes = run_server_arbitrage(current_config, order_books)
                record_timing("arbitrage_calculation", time.perf_counter() - arbitrage_started)
                if routes:
                    min_margin = float(arb.get("min_margin", 0.3))
                    try:
                        saved_count = save_arbitrage_routes(
                            routes, min_margin, current_config.get("revision", 0)
                        )
                        print("ARBITRAGE: в историю сохранено цепочек:", saved_count)
                    except sqlite3.Error as history_error:
                        print("ARBITRAGE HISTORY: ошибка записи SQLite ({})".format(
                            type(history_error).__name__
                        ))
                qualifying_routes = [
                    route for route in routes
                    if route["profit"] > 0 and arbitrage_route_meets_threshold(route, arb)
                ]
                best = qualifying_routes[0] if qualifying_routes else None
                if best and telegram_notification_enabled("arbitrage"):
                    msg = format_arbitrage_message(
                        best,
                        best.get("currency", arb.get("currency", "USDT")),
                        best.get("amount", arb.get("amount", 100)),
                    )
                    telegram_started = time.perf_counter()
                    telegram_ok = send_telegram_message(msg)
                    record_timing("telegram_arbitrage_send", time.perf_counter() - telegram_started)
                    if telegram_ok:
                        with lock:
                            monitor_metrics["arbitrage_signals"] += 1
                        print(
                            "ARBITRAGE: сигнал отправлен, маржа:",
                            round(best["margin"], 4), "%"
                        )

                if (
                    best and arb.get("auto_execution_enabled")
                    and not execution_active
                ):
                    try:
                        created = persist_arbitrage_execution_plan(
                            best, current_config
                        )
                        arbitrage_execution_wake_event.set()
                        print(
                            "ARBITRAGE AUTO: создана цепочка {}.".format(
                                created["execution_id"]
                            )
                        )
                    except (ValueError, RuntimeError, sqlite3.Error) as start_error:
                        print(
                            "ARBITRAGE AUTO: запуск цепочки отклонён ({}).".format(
                                type(start_error).__name__
                            )
                        )

            with lock:
                monitor_metrics["cycles"] += 1
                monitor_metrics["last_cycle_completed_at"] = utc_now()
                monitor_metrics["last_cycle_duration_seconds"] = round(
                    time.perf_counter() - cycle_started, 3
                )
                successful = monitor_metrics["successful_requests"]
                failed = monitor_metrics["failed_requests"]
                cycles = monitor_metrics["cycles"]

            print(
                "MONITOR: цикл #{}, пар: {}, успешных запросов: {}, "
                "ошибок: {}, контроллеров: {}, автоарбитраж: {}, время: {} сек.".format(
                    cycles, len(pairs), successful, failed,
                    configured_controllers if price_monitor_enabled else 0,
                    "вкл." if arbitrage_enabled else "выкл.",
                    round(time.perf_counter() - cycle_started, 2),
                )
            )

        except Exception as error:
            now = utc_now()
            update_metrics(
                last_error_at=now,
                last_error="Ошибка фонового цикла: {}: {}".format(
                    type(error).__name__, str(error)[:300]
                ),
                last_cycle_completed_at=now,
                last_cycle_duration_seconds=round(time.perf_counter() - cycle_started, 3),
            )
            print("MONITOR: ошибка фонового цикла ({})".format(
                type(error).__name__
            ))

        try:
            dispatch_arbitrage_execution_notifications()
        except Exception as notification_error:
            print(
                "ARBITRAGE AUTO: ошибка отправки итогового уведомления ({}).".format(
                    type(notification_error).__name__
                )
            )
        active_execution = (
            arbitrage_execution_store.get_active_execution()
            if arbitrage_execution_store is not None else None
        )
        with lock:
            interval = int(config.get("interval", 2)) if config else 2
            active = bool(config and (
                config.get("auto_enabled") or
                (config.get("arbitrage") or {}).get("enabled") or
                (config.get("arbitrage") or {}).get("auto_execution_enabled")
            ))
        wake_event.wait(interval if active else 1)



def reconcile_arbitrage_placement_result(command_id, status, result=None, error=None):
    """Attach the durable Bridge placement result to its execution leg."""
    if arbitrage_execution_store is None:
        return
    leg_ref = arbitrage_execution_store.find_leg_by_request_id(command_id)
    if leg_ref is None:
        return
    execution_id = leg_ref["execution_id"]
    leg_index = leg_ref["leg_index"]
    execution_before = arbitrage_execution_store.get_execution(execution_id)
    user_cancel_requested = bool(
        execution_before
        and execution_before.get("stop_reason") == "user_cancel_requested"
    )
    payload = result if isinstance(result, dict) else {}
    if (
        status == "failed" and not payload and error
        and str(error).startswith((
            "invalid_orders_place_", "expired [stage:",
            "unsupported_command_type [stage:",
        ))
    ):
        payload = {
            "outcome": "rejected",
            "reason": str(error),
            "diagnostics": {
                "diagnostic_stage": "validate_command",
                "worker_stage": "validate_command",
            },
        }
    outcome = payload.get("outcome")
    if status == "succeeded" and outcome == "confirmed":
        order_id = payload.get("order_id")
        if order_id is None or not str(order_id).isdigit():
            arbitrage_execution_store.attach_placement_result(
                execution_id, leg_index, command_id,
                command_state="uncertain",
            )
            arbitrage_execution_store.set_execution_state(
                execution_id, "paused",
                reason="confirmed_placement_without_order_id",
                current_leg=leg_index,
            )
            return
        arbitrage_execution_store.attach_placement_result(
            execution_id, leg_index, command_id,
            order_id=str(order_id), command_state="completed",
        )
        if user_cancel_requested:
            arbitrage_execution_store.set_leg_state(
                execution_id, leg_index, "cancel_requested",
                facts={"cancel_reason": "user_cancel_requested"},
            )
            arbitrage_execution_store.set_execution_state(
                execution_id, "cancelling_remainder",
                reason="user_cancel_requested",
                current_leg=leg_index,
                details={"order_id": str(order_id)},
            )
            try:
                request_order_close("Bynex", str(order_id), source="arbitrage")
            except Exception as cancel_error:
                arbitrage_execution_store.set_execution_state(
                    execution_id, "paused",
                    reason="user_cancel_request_failed",
                    current_leg=leg_index,
                    details={"error": str(cancel_error)[:500]},
                )
        else:
            arbitrage_execution_store.set_execution_state(
                execution_id, "order_open", current_leg=leg_index,
                details={"order_id": str(order_id)},
            )
        return

    uncertain = (
        outcome == "uncertain"
        or outcome not in ("rejected", "confirmed")
        or (status != "succeeded" and outcome == "confirmed")
    )
    arbitrage_execution_store.attach_placement_result(
        execution_id, leg_index, command_id,
        command_state="uncertain" if uncertain else "rejected",
    )
    reason = (
        payload.get("reason")
        or error
        or ("placement_result_uncertain" if uncertain else "placement_rejected")
    )
    arbitrage_execution_store.set_leg_state(
        execution_id, leg_index, "paused",
        facts={
            "placement_outcome": outcome or status,
            "placement_error": str(reason)[:500],
            "placement_diagnostics": (
                payload.get("diagnostics")
                if isinstance(payload.get("diagnostics"), dict) else {}
            ),
        },
    )
    arbitrage_execution_store.set_execution_state(
        execution_id, "paused",
        reason=str(reason)[:500],
        current_leg=leg_index,
    )


class BynexHandler(SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        # Count the lifetime of the connection, not each request. With HTTP
        # keep-alive one handler can process several requests on one connection.
        with lock:
            http_metrics["active_handlers"] += 1
            http_metrics["peak_active_handlers"] = max(
                http_metrics["peak_active_handlers"],
                http_metrics["active_handlers"],
            )
        try:
            return super().handle()
        finally:
            with lock:
                http_metrics["active_handlers"] = max(
                    0, http_metrics["active_handlers"] - 1
                )

    def handle_one_request(self):
        started = time.perf_counter()
        self._diagnostic_status = None
        self.raw_requestline = b""
        self.path = ""
        try:
            return super().handle_one_request()
        finally:
            if self.raw_requestline:
                route = urlparse(self.path).path or "unknown"
                record_http_request(
                    route,
                    time.perf_counter() - started,
                    self._diagnostic_status,
                )

    def send_response(self, code, message=None):
        self._diagnostic_status = code
        super().send_response(code, message)

    def end_headers(self):
        origin = self.headers.get("Origin")
        path = urlparse(self.path).path
        origin_allowed = (
            origin == GITHUB_ORIGIN
            or (
                origin in ("http://127.0.0.1:8000", "http://localhost:8000")
                and path in ("/api/orders/balance", "/api/orders/place", "/api/orders/placement-status")
            )
            or (
                origin == "http://127.0.0.1:8000"
                and path == "/api/diagnostics/events"
            )
            or (
                origin in ("http://127.0.0.1:8000", "http://localhost:8000")
                and path in ("/api/arbitrage/cancel", "/api/arbitrage/resume", "/api/arbitrage/force-cancel")
            )
            or wallet_origin_allowed(origin, path)
            or (
                origin == EXTENSION_ORIGIN
                and path == "/api/bridge-session"
            )
        )
        if origin_allowed:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
            self.send_header(
                "Access-Control-Allow-Methods", "GET, POST, OPTIONS"
            )
            self.send_header(
                "Access-Control-Allow-Headers", "Content-Type"
            )
        super().end_headers()

    def send_json(self, status, payload):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        parsed = urlparse(self.path)
        allowed_paths = (
            "/api/orderbook",
            "/api/config",
            "/api/telegram-notifications",
            "/api/status",
            "/api/wallet-balance",
            "/api/wallet-assets",
            "/api/wallet-extended",
            "/api/external-transfers",
            "/api/bynex-connection",
            "/api/orders",
            "/api/orders/snapshot",
            "/api/orders/transactions",
            "/api/orders/close",
            "/api/orders/balance",
            "/api/orders/place",
            "/api/orders/placement-status",
            "/api/arbitrage/history",
            "/api/arbitrage/manual-execute",
            "/api/arbitrage/cancel",
            "/api/arbitrage/resume",
            "/api/arbitrage/force-cancel",
            "/api/arbitrage/history/export",
            "/api/arbitrage/calculate",
            "/api/diagnostics/events",
            "/api/bridge-session",
            "/api/bridge-commands",
            "/api/bridge-command-status",
        )
        if parsed.path not in allowed_paths:
            self.send_error(404, "Not found")
            return
        origin = self.headers.get("Origin")
        origin_allowed = (
            origin == GITHUB_ORIGIN
            or (
                origin in ("http://127.0.0.1:8000", "http://localhost:8000")
                and parsed.path in ("/api/orders/balance", "/api/orders/place", "/api/orders/placement-status")
            )
            or (
                parsed.path == "/api/diagnostics/events"
                and origin == "http://127.0.0.1:8000"
            )
            or wallet_origin_allowed(origin, parsed.path)
            or (
                parsed.path == "/api/bridge-session"
                and origin == EXTENSION_ORIGIN
            )
        )
        if not origin_allowed:
            self.send_error(403, "Origin not allowed")
            return
        self.send_response(204)
        self.end_headers()

    def handle_bridge_websocket(self):
        origin = self.headers.get("Origin")
        if origin != EXTENSION_ORIGIN:
            self.send_error(403, "Origin not allowed")
            return
        if self.headers.get("Upgrade", "").lower() != "websocket":
            self.send_error(400, "WebSocket upgrade required")
            return
        if "upgrade" not in self.headers.get("Connection", "").lower():
            self.send_error(400, "Connection upgrade header required")
            return
        if self.headers.get("Sec-WebSocket-Version") != "13":
            self.send_error(426, "WebSocket version 13 required")
            return
        client_key = self.headers.get("Sec-WebSocket-Key", "")
        if not client_key:
            self.send_error(400, "Missing WebSocket key")
            return

        self.close_connection = True
        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", websocket_accept_value(client_key))
        self.end_headers()
        self.wfile.flush()
        self.connection.settimeout(10)

        def send_message(payload):
            self.connection.sendall(encode_websocket_text(payload))

        bridge_id = None
        try:
            hello = receive_websocket_message(self.connection, timeout=5)
            if not isinstance(hello, dict) or hello.get("type") != "hello":
                raise ValueError("Expected hello as the first WebSocket message")
            payload = hello.get("payload")
            if not isinstance(payload, dict):
                raise ValueError("Invalid hello payload")
            if hello.get("protocol") != PROTOCOL_VERSION:
                raise ValueError("Unsupported Bridge protocol version")
            ticket = payload.get("ticket")
            bridge_id = payload.get("bridge_id")
            if not bridge_ticket_store.consume(ticket):
                raise ValueError("Invalid or expired Bridge ticket")
            if not isinstance(bridge_id, str) or not 8 <= len(bridge_id) <= 128:
                raise ValueError("Invalid bridge_id")

            now = utc_now()
            with lock:
                bridge_connection_state.update({
                    "status": "connected",
                    "bridge_id": bridge_id,
                    "connected_at": now,
                    "last_contact_at": now,
                    "last_error": None,
                })
            current_settings, _ = load_settings()
            send_message({
                "protocol": PROTOCOL_VERSION,
                "message_id": str(uuid.uuid4()),
                "type": "welcome",
                "sent_at": utc_now(),
                "payload": {
                    "connection_id": str(uuid.uuid4()),
                    "server_time": utc_now(),
                    "heartbeat_interval_sec": 20,
                    "config_revision": current_settings["revision"],
                },
            })
            send_message({
                "protocol": PROTOCOL_VERSION,
                "message_id": str(uuid.uuid4()),
                "type": "bridge_config",
                "sent_at": utc_now(),
                "payload": {
                    "revision": current_settings["revision"],
                    "settings": current_settings["bridge"],
                },
            })
            pending = bridge_command_store.pending(after_seq=0, limit=100)
            send_message({
                "protocol": PROTOCOL_VERSION,
                "message_id": str(uuid.uuid4()),
                "type": "sync_result",
                "sent_at": utc_now(),
                "payload": {
                    "pending_command_ids": [item["command_id"] for item in pending],
                    "last_seq": max([item["seq"] for item in pending], default=0),
                },
            })

            sent_this_connection = set()
            last_message_at = time.monotonic()
            while not stop_event.is_set():
                incoming = receive_websocket_message(self.connection, timeout=0.25)
                if time.monotonic() - last_message_at > 65:
                    raise TimeoutError("Bridge heartbeat timeout")
                if incoming is not None:
                    last_message_at = time.monotonic()
                if isinstance(incoming, dict) and incoming.get("_control") == "ping":
                    self.connection.sendall(encode_websocket_control(0xA, incoming.get("_data", b"")))
                elif isinstance(incoming, dict) and incoming.get("_control") == "pong":
                    pass
                elif incoming is not None:
                    if not isinstance(incoming, dict) or incoming.get("protocol") != PROTOCOL_VERSION:
                        raise ValueError("Invalid Bridge message envelope")
                    kind = incoming.get("type")
                    data = incoming.get("payload")
                    if not isinstance(data, dict):
                        raise ValueError("Invalid Bridge message payload")
                    command_id = data.get("command_id")
                    if kind == "ack" and isinstance(command_id, str):
                        ack_reason = data.get("reason")
                        diagnostic_stage = data.get("diagnostic_stage")
                        if diagnostic_stage:
                            ack_reason = "{} [stage: {}]".format(
                                ack_reason or "rejected", str(diagnostic_stage)[:120]
                            )
                        bridge_command_store.apply_ack(
                            command_id, data.get("status"), ack_reason
                        )
                        arbitrage_execution_wake_event.set()
                    elif kind == "command_status" and isinstance(command_id, str):
                        bridge_command_store.apply_status(command_id, data.get("status"))
                        arbitrage_execution_wake_event.set()
                    elif kind == "result" and isinstance(command_id, str):
                        stored = bridge_command_store.apply_result(
                            command_id, data.get("status"),
                            result=data.get("result"), error=data.get("error")
                        )
                        if stored:
                            try:
                                with arbitrage_execution_lock:
                                    reconcile_arbitrage_placement_result(
                                        command_id, data.get("status"),
                                        result=data.get("result"), error=data.get("error")
                                    )
                            except (ValueError, sqlite3.Error) as execution_error:
                                print("ARBITRAGE EXECUTION: результат размещения не согласован ({}).".format(
                                    type(execution_error).__name__
                                ))
                            arbitrage_execution_wake_event.set()
                        send_message({
                            "protocol": PROTOCOL_VERSION,
                            "message_id": str(uuid.uuid4()),
                            "type": "server_ack",
                            "sent_at": utc_now(),
                            "payload": {"command_id": command_id, "stored": bool(stored)},
                        })
                    elif kind == "ping":
                        send_message({
                            "protocol": PROTOCOL_VERSION,
                            "message_id": str(uuid.uuid4()),
                            "type": "pong",
                            "sent_at": utc_now(),
                            "payload": {"client_time": data.get("client_time")},
                        })
                    elif kind == "sync":
                        completed_results = data.get("results", [])
                        if not isinstance(completed_results, list) or len(completed_results) > 100:
                            raise ValueError("Invalid sync results")
                        for cached_result in completed_results:
                            if not isinstance(cached_result, dict):
                                continue
                            cached_id = cached_result.get("command_id")
                            cached_status = cached_result.get("status")
                            if isinstance(cached_id, str) and cached_status in ("succeeded", "failed"):
                                stored = bridge_command_store.apply_result(
                                    cached_id, cached_status,
                                    result=cached_result.get("result"),
                                    error=cached_result.get("error")
                                )
                                if stored:
                                    try:
                                        with arbitrage_execution_lock:
                                            reconcile_arbitrage_placement_result(
                                                cached_id, cached_status,
                                                result=cached_result.get("result"),
                                                error=cached_result.get("error")
                                            )
                                    except (ValueError, sqlite3.Error) as execution_error:
                                        print("ARBITRAGE EXECUTION: сохранённый результат не согласован ({}).".format(
                                            type(execution_error).__name__
                                        ))
                                    arbitrage_execution_wake_event.set()
                                send_message({
                                    "protocol": PROTOCOL_VERSION,
                                    "message_id": str(uuid.uuid4()),
                                    "type": "server_ack",
                                    "sent_at": utc_now(),
                                    "payload": {"command_id": cached_id, "stored": bool(stored)},
                                })
                        current_pending = bridge_command_store.pending(
                            after_seq=max(0, int(data.get("last_seq", 0))), limit=100
                        )
                        send_message({
                            "protocol": PROTOCOL_VERSION,
                            "message_id": str(uuid.uuid4()),
                            "type": "sync_result",
                            "sent_at": utc_now(),
                            "payload": {
                                "pending_command_ids": [item["command_id"] for item in current_pending],
                                "last_seq": max([item["seq"] for item in current_pending], default=0),
                            },
                        })
                    else:
                        raise ValueError("Unsupported Bridge message type")
                    with lock:
                        bridge_connection_state["last_contact_at"] = utc_now()

                try:
                    updated_config = bridge_config_updates.get_nowait()
                except queue.Empty:
                    updated_config = None
                if updated_config is not None:
                    send_message({
                        "protocol": PROTOCOL_VERSION,
                        "message_id": str(uuid.uuid4()),
                        "type": "bridge_config",
                        "sent_at": utc_now(),
                        "payload": updated_config,
                    })

                for command in bridge_command_store.pending(after_seq=0, limit=100):
                    command_id = command["command_id"]
                    if command_id in sent_this_connection:
                        continue
                    if command["expires_at_epoch"] <= time.time():
                        continue
                    bridge_command_store.mark_sent(command_id)
                    send_message({
                        "protocol": PROTOCOL_VERSION,
                        "message_id": str(uuid.uuid4()),
                        "type": "command",
                        "sent_at": utc_now(),
                        "payload": {
                            "command_id": command_id,
                            "seq": command["seq"],
                            "command_type": command["command_type"],
                            "params": command["params"],
                            "created_at": command["created_at"],
                            "expires_at": command["expires_at"],
                            "attempt": command["attempt"],
                        },
                    })
                    sent_this_connection.add(command_id)
        except (ConnectionError, OSError, ValueError, KeyError, TypeError) as error:
            with lock:
                bridge_connection_state["last_error"] = str(error)[:500]
        finally:
            with lock:
                bridge_connection_state["status"] = "disconnected"
                bridge_connection_state["last_contact_at"] = utc_now()
            try:
                self.connection.sendall(encode_websocket_control(0x8))
            except OSError:
                pass

    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/bridge-ws":
            self.handle_bridge_websocket()
            return

        # SQLite-файл истории и его служебные файлы не должны раздаваться
        # как статические ресурсы SimpleHTTPRequestHandler.
        if (
            parsed.path == "/diagnostics"
            or parsed.path.startswith("/diagnostics/")
            or parsed.path in (
                "/arbitrage_history.db",
                "/arbitrage_history.db-wal",
                "/arbitrage_history.db-shm",
                "/arbitrage_history.db-journal",
                "/balance_history.db",
                "/balance_history.db-wal",
                "/balance_history.db-shm",
                "/balance_history.db-journal",
                "/bridge_commands.db",
                "/bridge_commands.db-wal",
                "/bridge_commands.db-shm",
                "/bridge_commands.db-journal",
            )
        ):
            self.send_error(404, "Not found")
            return


        if parsed.path == "/api/orderbook":
            params = parse_qs(parsed.query)
            pair = params.get("pair", ["USDT-BYN"])[0].upper()

            if pair not in PAIRS:
                self.send_error(400, "Unsupported trading pair")
                return

            current_stage = "semaphore_wait"
            stage_started = time.perf_counter()
            semaphore_acquired = False
            response_started = False

            def add_diagnostic(stage, error_type, message, duration_ms=None):
                diagnostic_event_store.add_event({
                    "source": "backend",
                    "pair": pair,
                    "stage": stage,
                    "duration_ms": duration_ms,
                    "attempt": 1,
                    "max_attempts": 1,
                    "error_type": error_type,
                    "message": message,
                })

            try:
                request = Request(
                    API_BASE + pair,
                    headers={
                        "User-Agent": "Mozilla/5.0",
                        "Accept": "application/json",
                        "Referer": "https://bynex.io/",
                    },
                )

                # 1. Ожидание semaphore
                semaphore_wait_started = time.perf_counter()

                semaphore_acquired = orderbook_upstream_semaphore.acquire(
                    timeout=get_server_settings()["orderbook_semaphore_wait_seconds"]
                )

                semaphore_wait_duration = (
                    time.perf_counter() - semaphore_wait_started
                )

                record_timing(
                    "http_orderbook_semaphore_wait",
                    semaphore_wait_duration,
                    pair,
                )

                if not semaphore_acquired:
                    add_diagnostic(
                        "semaphore_wait",
                        "timeout",
                        "Upstream semaphore wait timed out",
                        round(semaphore_wait_duration * 1000),
                    )

                    record_orderbook_result(
                        pair, False, "Semaphore wait timeout"
                    )

                    self.send_error(
                        504,
                        "Timed out waiting for upstream connection"
                    )
                    return

                # 2. Получение HTTP-ответа BYNEX
                current_stage = "upstream_http"
                stage_started = time.perf_counter()

                try:
                    response = urlopen(request, timeout=get_server_settings()["bynex_request_timeout_seconds"])
                finally:
                    record_timing(
                        "http_orderbook_upstream_http",
                        time.perf_counter() - stage_started,
                        pair,
                    )

                # 3. Чтение тела ответа
                current_stage = "upstream_response_read"
                stage_started = time.perf_counter()

                try:
                    with response:
                        data = response.read()
                finally:
                    record_timing(
                        "http_orderbook_response_read",
                        time.perf_counter() - stage_started,
                        pair,
                    )

                # 4. Разбор JSON
                current_stage = "upstream_json_parse"
                stage_started = time.perf_counter()

                try:
                    parsed_book = json.loads(data.decode("utf-8"))

                    if not isinstance(parsed_book, dict):
                        raise ValueError("Invalid order book structure")

                finally:
                    record_timing(
                        "http_orderbook_json_parse",
                        time.perf_counter() - stage_started,
                        pair,
                    )

                # 5. Проверка содержимого стакана
                current_stage = "empty_orderbook"
                stage_started = time.perf_counter()

                if not parsed_book.get("bids") or not parsed_book.get("asks"):
                    raise ValueError("Empty order book")

                # Upstream успешно вернул корректный стакан
                record_orderbook_result(pair, True)

                # 6. Отправка ответа клиенту
                current_stage = "response_to_client"
                stage_started = time.perf_counter()

                self.send_response(200)
                self.send_header(
                    "Content-Type",
                    "application/json; charset=utf-8"
                )
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()

                response_started = True
                try:
                    self.wfile.write(data)
                finally:
                    record_timing(
                        "http_orderbook_response_to_client",
                        time.perf_counter() - stage_started,
                        pair,
                    )

            except HTTPError as error:
                duration_ms = round(
                    (time.perf_counter() - stage_started) * 1000
                )

                add_diagnostic(
                    current_stage,
                    "http_error",
                    "BYNEX returned an HTTP error",
                    duration_ms,
                )

                record_orderbook_result(
                    pair, False, "HTTP {}".format(error.code)
                )

                error_code = error.code
                error.close()

                if not response_started:
                    self.send_error(
                        error_code,
                        "BYNEX API returned an HTTP error"
                    )

            except Exception as error:
                duration_ms = round(
                    (time.perf_counter() - stage_started) * 1000
                )

                if current_stage == "empty_orderbook":
                    error_type = "empty_orderbook"
                    message = "BYNEX returned an empty order book"

                elif current_stage == "upstream_json_parse":
                    error_type = "invalid_json"
                    message = "Cannot parse BYNEX JSON response"

                elif current_stage == "response_to_client":
                    error_type = "client_error"
                    message = "Cannot send order book to client"

                elif isinstance(error, TimeoutError):
                    error_type = "timeout"
                    message = "Upstream request timed out"

                elif isinstance(error, URLError):
                    if isinstance(error.reason, TimeoutError):
                        error_type = "timeout"
                        message = "Upstream request timed out"
                    else:
                        error_type = "network"
                        message = "Upstream network error"

                elif isinstance(error, OSError):
                    error_type = "network"
                    message = "Upstream connection error"

                else:
                    error_type = "upstream_error"
                    message = "Unexpected order book processing error"

                add_diagnostic(
                    current_stage,
                    error_type,
                    message,
                    duration_ms,
                )

                if current_stage != "response_to_client":
                    record_orderbook_result(
                        pair, False, message
                    )

                    if not response_started:
                        self.send_error(
                            502,
                            "Cannot retrieve a valid BYNEX order book"
                        )

            finally:
                if semaphore_acquired:
                    orderbook_upstream_semaphore.release()

            return

        if parsed.path == "/api/wallet-balance":
            with lock:
                self.send_json(200, dict(wallet_balance_state))
            return

        if parsed.path == "/api/wallet-assets":
            with lock:
                self.send_json(200, dict(wallet_assets_state))
            return

        if parsed.path == "/api/bynex-connection":
            with lock:
                state = dict(bynex_connection_state)
                now = time.time()
                state["page_online"] = bool(
                    state["last_seen_at"] and
                    now - datetime.fromisoformat(state["last_seen_at"]).timestamp() <= 45
                )
                self.send_json(200, state)
            return

        if parsed.path == "/api/orders":
            retry_order_notifications()
            self.send_json(200, get_orders_snapshot())
            return

        if parsed.path == "/api/arbitrage/history/export":
            try:
                content_type, content = export_arbitrage_history(parse_qs(parsed.query))
                data = content.encode("utf-8-sig" if content_type.startswith("text/csv") else "utf-8")
                filename = "arbitrage_history_{}.{}".format(
                    datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S"),
                    "csv" if content_type.startswith("text/csv") else "json",
                )
                self.send_response(200)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Disposition", 'attachment; filename="{}"'.format(filename))
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(data)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/history":
            params = parse_qs(parsed.query)
            try:
                execution_id = params.get("execution_id", [None])[0]
                if execution_id is not None:
                    item = (
                        arbitrage_execution_store.get_execution(execution_id)
                        if arbitrage_execution_store is not None else None
                    )
                    if item is None:
                        self.send_json(404, {"error": "Исполнение не найдено"})
                    else:
                        self.send_json(200, item)
                    return
                record_id = params.get("id", [None])[0]
                if record_id is not None:
                    try:
                        record_id = int(record_id)
                    except (TypeError, ValueError):
                        self.send_json(400, {"error": "Некорректный идентификатор записи"})
                        return
                    item = get_arbitrage_history_detail(record_id)
                    if item is None:
                        self.send_json(404, {"error": "Запись не найдена"})
                    else:
                        self.send_json(200, item)
                else:
                    history = get_arbitrage_history(params)
                    if arbitrage_execution_store is not None:
                        history["executions"] = arbitrage_execution_store.list_history(
                            limit=min(1000, max(1, int(params.get("execution_limit", ["100"])[0])))
                        )
                        history["active_execution"] = arbitrage_execution_store.get_active_execution()
                    else:
                        history["executions"] = []
                        history["active_execution"] = None
                    self.send_json(200, history)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/diagnostics/events":
            params = parse_qs(parsed.query)

            pair = params.get("pair", [None])[0]
            raw_limit = params.get("limit", ["200"])[0]

            try:
                limit = int(raw_limit)
            except (TypeError, ValueError):
                self.send_json(400, {
                    "error": "Некорректный лимит событий"
                })
                return

            max_events = diagnostic_event_store.max_events
            if limit < 1 or limit > max_events:
                self.send_json(400, {
                    "error": "Лимит должен быть от 1 до {}".format(max_events)
                })
                return

            if pair is not None:
                pair = pair.upper()
                if pair not in PAIRS:
                    self.send_json(400, {
                        "error": "Неизвестная торговая пара"
                    })
                    return

            events = diagnostic_event_store.get_events(
                pair=pair,
                limit=limit
            )

            self.send_json(200, {
                "events": events,
                "count": len(events)
            })
            return

        if parsed.path == "/api/orders/placement-status":
            origin = self.headers.get("Origin")
            local_client = self.client_address[0] in ("127.0.0.1", "::1")
            if origin not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ) and not (origin is None and local_client):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            params = parse_qs(parsed.query)
            command_id = params.get("command_id", [""])[0]
            if not command_id or len(command_id) > 128:
                self.send_json(400, {"error": "Invalid command_id"})
                return
            item = bridge_command_store.get(command_id)
            if item is None:
                self.send_json(404, {"error": "Command not found"})
            else:
                self.send_json(200, item)
            return

        if parsed.path == "/api/bridge-command-status":
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                self.send_json(403, {"error": "Loopback access required"})
                return
            params = parse_qs(parsed.query)
            command_id = params.get("command_id", [""])[0]
            item = bridge_command_store.get(command_id)
            if item is None:
                self.send_json(404, {"error": "Command not found"})
            else:
                self.send_json(200, item)
            return

        if parsed.path == "/api/telegram-notifications":
            with lock:
                self.send_json(200, dict(telegram_notification_settings))
            return

        if parsed.path == "/api/config":
            with lock:
                self.send_json(200, config)
            return

        if parsed.path == "/api/balance-history":
            params = parse_qs(parsed.query)
            period = params.get("period", ["30d"])[0]
            try:
                if balance_history is None:
                    raise RuntimeError("История баланса не инициализирована")
                self.send_json(200, balance_history.get_history(period))
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except Exception as error:
                self.send_json(500, {"error": str(error)})
            return

        if parsed.path == "/api/status":
            with lock:
                diagnostics = dict(monitor_metrics)
                diagnostics["orderbook_pairs"] = {
                    pair: dict(values)
                    for pair, values in monitor_metrics["orderbook_pairs"].items()
                }
                diagnostics["thread_alive"] = bool(
                    monitor_thread and monitor_thread.is_alive()
                )
                diagnostics["auto_arbitrage_enabled"] = bool(
                    (config.get("arbitrage") or {}).get("enabled")
                )
                self.send_json(200, {
                    "auto_enabled": config["auto_enabled"],
                    "revision": config["revision"],
                    "controllers": dict(status_state),
                    "wallet_balance": dict(wallet_balance_state),
                    "wallet_assets": dict(wallet_assets_state),
                    "diagnostics": diagnostics,
                    "http_diagnostics": http_metrics_snapshot(),
                    "timings": summarize_timings(),
                    "timings_capacity_per_metric": DIAGNOSTICS_ROLLING,
                    "bridge_channel": dict(bridge_connection_state),
                    "server_time": utc_now(),
                })
            return

        super().do_GET()

    def do_POST(self):
        global admin_settings
        parsed = urlparse(self.path)

        if parsed.path == "/api/bridge-session":
            if self.headers.get("Origin") != EXTENSION_ORIGIN:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            ticket = bridge_ticket_store.issue()
            self.send_json(200, {"ticket": ticket, "expires_in_sec": 30})
            return

        if parsed.path == "/api/bridge-config-publish":
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                self.send_json(403, {"error": "Loopback access required"})
                return
            origin = self.headers.get("Origin")
            if origin not in (None, "http://127.0.0.1:8000", "http://localhost:8000"):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024:
                    raise ValueError("Invalid request size")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict) or type(payload.get("revision")) is not int:
                    raise ValueError("Invalid configuration revision")
                current_settings, _ = load_settings()
                if payload["revision"] != current_settings["revision"]:
                    raise ValueError("Configuration revision does not match saved settings")
                # Keep server-side execution polling and timeout settings live
                # after the admin UI saves a new revision.
                admin_settings = current_settings
                update = {
                    "revision": current_settings["revision"],
                    "settings": current_settings["bridge"],
                }
                try:
                    bridge_config_updates.get_nowait()
                except queue.Empty:
                    pass
                bridge_config_updates.put_nowait(update)
                self.send_json(202, {"accepted": True, "revision": current_settings["revision"]})
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/bridge-commands":
            if self.client_address[0] not in ("127.0.0.1", "::1"):
                self.send_json(403, {"error": "Loopback access required"})
                return
            origin = self.headers.get("Origin")
            if origin not in (None, "http://127.0.0.1:8000", "http://localhost:8000"):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Invalid request size")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Expected JSON object")
                command = bridge_command_store.enqueue(
                    payload.get("command_type", "diagnostics.ping"),
                    payload.get("params", {}),
                    payload.get("ttl_seconds", 60),
                )
                self.send_json(202, command)
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return


        if parsed.path == "/api/diagnostics/events":
            if self.headers.get("Origin") not in (
                GITHUB_ORIGIN,
                "http://127.0.0.1:8000"
            ):
                self.send_json(403, {"error": "Origin not allowed"})
                return

            try:
                length = int(self.headers.get("Content-Length", "0"))

                if length <= 0 or length > 4096:
                    self.send_json(400, {
                        "error": "Некорректный размер запроса"
                    })
                    return

                payload = json.loads(
                    self.rfile.read(length).decode("utf-8")
                )

                if not isinstance(payload, dict):
                    self.send_json(400, {
                        "error": "Ожидался JSON-объект"
                    })
                    return

                result = diagnostic_event_store.add_event_result(payload)

                if result == "accepted":
                    self.send_json(202, {"accepted": True})
                elif result == "rate_limited":
                    self.send_json(429, {
                        "error": "Превышен лимит диагностических событий"
                    })
                else:
                    self.send_json(400, {
                        "error": "Некорректное диагностическое событие"
                    })

            except (ValueError, UnicodeDecodeError):
                self.send_json(400, {
                    "error": "Некорректный JSON"
                })

            return

        if parsed.path == "/api/arbitrage/calculate":
            if self.headers.get("Origin") not in (GITHUB_ORIGIN, "http://127.0.0.1:8000"):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 2 * 1024 * 1024:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                books = payload.get("order_books")
                assets = payload.get("assets")
                if not isinstance(books, list) or len(books) > len(PAIRS):
                    raise ValueError("Некорректный список стаканов")
                if not isinstance(assets, list) or not assets or len(assets) > 20:
                    raise ValueError("Некорректный список стартовых активов")
                validated_books = []
                for item in books:
                    if not isinstance(item, dict):
                        raise ValueError("Некорректный стакан")
                    pair = str(item.get("pair", "")).upper()
                    book = item.get("book")
                    if pair not in PAIRS or not isinstance(book, dict):
                        raise ValueError("Неизвестная пара или некорректный стакан")
                    sides = {}
                    for side in ("bids", "asks"):
                        levels = book.get(side)
                        if not isinstance(levels, list) or len(levels) > 1000:
                            raise ValueError("Некорректная глубина стакана " + pair)
                        clean_levels = []
                        for level in levels:
                            if not isinstance(level, dict):
                                continue
                            price = level.get("price")
                            volume = level.get("volume")
                            if isinstance(price, bool) or isinstance(volume, bool):
                                continue
                            try:
                                price = float(price)
                                volume = float(volume)
                            except (TypeError, ValueError):
                                continue
                            if (
                                not math.isfinite(price) or not math.isfinite(volume)
                                or price <= 0 or volume <= 0
                            ):
                                continue
                            clean_levels.append({"price": price, "volume": volume})
                        sides[side] = clean_levels
                    if sides["bids"] and sides["asks"]:
                        validated_books.append({"pair": pair, "book": sides})
                validated_assets = []
                for asset in assets:
                    if not isinstance(asset, dict):
                        raise ValueError("Некорректный стартовый актив")
                    currency = str(asset.get("currency", "")).upper()
                    amount = asset.get("amount")
                    if (
                        currency not in SUPPORTED_STARTING_CURRENCIES
                        or isinstance(amount, bool)
                        or not isinstance(amount, (int, float))
                        or not math.isfinite(amount) or amount <= 0
                    ):
                        raise ValueError("Некорректная валюта или сумма стартового актива")
                    validated_assets.append({"currency": currency, "amount": float(amount)})
                fee = payload.get("fee")
                min_margin = payload.get("min_margin", 0.0)
                if (
                    isinstance(fee, bool) or not isinstance(fee, (int, float))
                    or not math.isfinite(fee) or fee < 0 or fee >= 1
                    or isinstance(min_margin, bool) or not isinstance(min_margin, (int, float))
                    or not math.isfinite(min_margin)
                ):
                    raise ValueError("Некорректные параметры комиссии или маржи")
                routes = calculate_arbitrage_routes(
                    validated_books, validated_assets, float(fee), float(min_margin)
                )
                self.send_json(200, {"routes": routes, "received_pairs": [item["pair"] for item in validated_books]})
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path in ("/api/orders/balance", "/api/orders/place"):
            if self.headers.get("Origin") not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                if parsed.path == "/api/orders/balance":
                    command = request_order_balance(payload.get("pair"))
                    self.send_json(202, {
                        "command_id": command["command_id"],
                        "status": command["status"],
                        "taker_fee": format(DEFAULT_TAKER_FEE, "f"),
                        **pair_rules(payload.get("pair").upper().strip()),
                    })
                else:
                    result = request_order_placement(
                        payload.get("pair"), payload.get("side"),
                        payload.get("price"), payload.get("amount"),
                        payload.get("request_id"), source="manual"
                    )
                    self.send_json(202 if result["created"] else 200, result)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except RuntimeError as error:
                self.send_json(503, {"error": str(error)})
            except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/orders/close":
            if self.headers.get("Origin") not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                exchange_name = str(payload.get("exchange_name", "Bynex")).strip()
                order_id = str(payload.get("order_id", "")).strip()
                result = request_order_close(
                    exchange_name, order_id, source="manual"
                )
                status = 202 if result.get("created") else 200
                self.send_json(status, result)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except RuntimeError as error:
                self.send_json(503, {"error": str(error)})
            except (TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/orders/snapshot":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024 * 1024:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict) or not isinstance(payload.get("orders"), list):
                    raise ValueError("Ожидался список открытых ордеров")
                if len(payload["orders"]) > 1000:
                    raise ValueError("Слишком много ордеров в одном запросе")
                pending_ids = accept_open_orders_snapshot(payload["orders"])
                self.send_json(200, {"ok": True, "pending_ids": pending_ids})
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/orders/history":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024 * 1024:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался объект истории ордеров")
                exchange_name = str(payload.get("exchange_name", "Bynex")).strip()
                category = str(payload.get("category", "")).strip()
                records = payload.get("records")
                if exchange_name != "Bynex":
                    raise ValueError("Неподдерживаемая биржа")
                if category not in ("canceled", "partlyCompleted", "completed"):
                    raise ValueError("Некорректная категория истории")
                if not isinstance(records, list) or len(records) > 500:
                    raise ValueError("Ожидался список записей истории (до 500)")
                processed = []
                for record in records:
                    result = process_order_history(exchange_name, category, record)
                    if result is not None:
                        processed.append({
                            "id": result.get("id"),
                            "exchange_name": result.get("exchange_name", exchange_name),
                            "state": result.get("state"),
                            "final_status": result.get("final_status"),
                        })
                self.send_json(200, {
                    "ok": True,
                    "received": len(records),
                    "processed": processed,
                })
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            except Exception as error:
                self.send_json(500, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/manual-execute":
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "")
            same_host_origin = False
            if origin:
                try:
                    parsed_origin = urlparse(origin)
                    same_host_origin = parsed_origin.scheme in ("http", "https") and parsed_origin.netloc == host
                except ValueError:
                    same_host_origin = False
            if origin not in (GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000") and not same_host_origin:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                history_id = payload.get("history_id")
                if isinstance(history_id, bool) or not isinstance(history_id, int) or history_id <= 0:
                    raise ValueError("Некорректный идентификатор расчёта")
                if arbitrage_execution_store is None:
                    raise RuntimeError("Хранилище автоисполнения не инициализировано")
                if arbitrage_execution_store.get_active_execution() is not None:
                    raise ValueError("Уже выполняется другая арбитражная цепочка")
                history_item = get_arbitrage_history_detail(history_id)
                if history_item is None:
                    raise ValueError("Расчётная цепочка не найдена в истории")
                if not history_item.get("is_current", False):
                    raise ValueError("Расчётная цепочка устарела; исполнить можно только актуальную цепочку")
                route = history_item.get("route") or {}
                try:
                    route_profit = float(route.get("profit"))
                except (AttributeError, TypeError, ValueError):
                    raise ValueError("В сохранённом расчёте отсутствует корректная прибыль") from None
                if not math.isfinite(route_profit) or route_profit <= 0:
                    raise ValueError("Ручное исполнение разрешено только для цепочки с прибылью больше нуля")
                with lock:
                    current = json.loads(json.dumps(config)) if isinstance(config, dict) else {}
                created = persist_arbitrage_execution_plan(
                    route, current, execution_mode="manual"
                )
                self.send_json(200, {
                    "ok": True,
                    "execution_id": created["execution_id"],
                    "mode": "manual",
                    "history_id": history_id,
                    "start_currency": created["start_currency"],
                    "start_amount": created["start_amount"],
                })
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error, OSError) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/live-test/start":
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "")
            same_host_origin = False
            if origin:
                try:
                    parsed_origin = urlparse(origin)
                    same_host_origin = parsed_origin.scheme in ("http", "https") and parsed_origin.netloc == host
                except ValueError:
                    same_host_origin = False
            if origin not in (GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000") and not same_host_origin:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                with lock:
                    current = json.loads(json.dumps(config)) if isinstance(config, dict) else {}
                arb = current.get("arbitrage") or {}
                if arb.get("auto_execution_enabled", False):
                    raise ValueError("Сначала выключите обычное автоисполнение")
                if arbitrage_execution_store is None or arbitrage_execution_store.get_active_execution() is not None:
                    raise ValueError("Уже выполняется другая цепочка или хранилище недоступно")
                books = []
                for pair in ("USDT-USD", "SOL-USD", "SOL-USDT"):
                    bids, asks, _fetched = refresh_orderbook(pair, max_age_seconds=0)
                    if not bids or not asks:
                        raise ValueError("Нет актуального стакана для " + pair)
                    books.append({"pair": pair, "book": {"bids": bids, "asks": asks}})
                route = build_live_test_route(books, float(arb.get("fee", 0.1)) / 100.0)
                if route is None:
                    raise ValueError("Не удалось рассчитать все три этапа тестовой цепочки")
                if len(build_arbitrage_execution_plan(route)["legs"]) != 3:
                    raise ValueError("Тестовый маршрут должен содержать ровно три этапа")
                created = persist_arbitrage_execution_plan(route, current, execution_mode="live_test")
                self.send_json(200, {"ok": True, "execution_id": created["execution_id"],
                    "mode": "live_test", "start_currency": "USDT", "start_amount": "2",
                    "route": ["USDT", "USD", "SOL", "USDT"],
                    "forecast_profit": route.get("profit"), "forecast_margin": route.get("margin")})
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error, OSError) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/active-order":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                self.send_json(200, get_active_arbitrage_order_polling_state())
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/poll-diagnostics":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 64 * 1024:
                    raise ValueError("Некорректный размер диагностики опроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался объект диагностики опроса")
                execution_id = str(payload.get("execution_id") or "").strip()
                order_id = str(payload.get("order_id") or "").strip()
                leg_index = payload.get("leg_index")
                if (not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", execution_id)
                        or not order_id or len(order_id) > 80
                        or isinstance(leg_index, bool) or not isinstance(leg_index, int)
                        or not isinstance(payload.get("diagnostics"), dict)):
                    raise ValueError("Некорректные параметры диагностики опроса")
                if arbitrage_execution_store is None:
                    raise RuntimeError("Хранилище арбитража недоступно")
                # The leg may have completed the whole chain before this
                # diagnostic POST arrives. The store validates the exact order ID.
                result = arbitrage_execution_store.record_poll_diagnostics(
                    execution_id, leg_index, order_id, payload["diagnostics"]
                )
                self.send_json(200, {"ok": True, "recorded": bool(result)})
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/resume":
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "")
            same_host_origin = False
            if origin:
                try:
                    parsed_origin = urlparse(origin)
                    same_host_origin = (
                        parsed_origin.scheme in ("http", "https")
                        and parsed_origin.netloc == host
                    )
                except ValueError:
                    same_host_origin = False
            if origin not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ) and not same_host_origin:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                execution_id = str(payload.get("execution_id") or "").strip()
                if not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", execution_id):
                    raise ValueError("Некорректный идентификатор цепочки")
                result = request_arbitrage_chain_resume(execution_id)
                self.send_json(200, result)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/force-cancel":
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "")
            same_host_origin = False
            if origin:
                try:
                    parsed_origin = urlparse(origin)
                    same_host_origin = (
                        parsed_origin.scheme in ("http", "https")
                        and parsed_origin.netloc == host
                    )
                except ValueError:
                    same_host_origin = False
            if origin not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ) and not same_host_origin:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                execution_id = str(payload.get("execution_id") or "").strip()
                if not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", execution_id):
                    raise ValueError("Некорректный идентификатор цепочки")
                result = request_arbitrage_chain_force_cancel(execution_id)
                self.send_json(200, {
                    "ok": True,
                    "execution_id": execution_id,
                    "state": result.get("state"),
                    "result_status": result.get("result_status"),
                })
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/arbitrage/cancel":
            origin = self.headers.get("Origin")
            host = self.headers.get("Host", "")
            same_host_origin = False
            if origin:
                try:
                    parsed_origin = urlparse(origin)
                    same_host_origin = (
                        parsed_origin.scheme in ("http", "https")
                        and parsed_origin.netloc == host
                    )
                except ValueError:
                    same_host_origin = False
            if origin not in (
                GITHUB_ORIGIN, "http://127.0.0.1:8000", "http://localhost:8000"
            ) and not same_host_origin:
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                execution_id = str(payload.get("execution_id") or "").strip()
                if not re.fullmatch(r"[A-Za-z0-9_-]{16,128}", execution_id):
                    raise ValueError("Некорректный идентификатор цепочки")
                result = request_arbitrage_chain_cancel(execution_id)
                self.send_json(200, result)
            except ValueError as error:
                self.send_json(400, {"error": str(error)})
            except (RuntimeError, sqlite3.Error) as error:
                self.send_json(503, {"error": str(error)})
            return

        if parsed.path == "/api/orders/transactions":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 1024 * 512:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался объект результата транзакций")
                order_id = str(payload.get("order_id", "")).strip()
                transactions = payload.get("transactions")
                open_order_absent = payload.get("open_order_absent", False)
                if not isinstance(open_order_absent, bool):
                    raise ValueError("Некорректный признак отсутствия ордера в открытых")
                if not order_id or len(order_id) > 80 or not isinstance(transactions, list):
                    raise ValueError("Некорректные данные транзакций")
                if len(transactions) > 10000:
                    raise ValueError("Слишком много транзакций")
                result = process_order_transactions(
                    order_id, transactions, open_order_absent=open_order_absent
                )
                self.send_json(200, {
                    "ok": True,
                    "processed": result is not None,
                    "close_confirmed": bool(result and result.get("close_confirmed")),
                    "order": result,
                })
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/wallet-balance":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return

            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 4096:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return

                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")

                currency = str(payload.get("currency", "")).upper().strip()
                balance = payload.get("balance")

                if currency not in ("BYN", "USD", "BTC"):
                    raise ValueError("Неподдерживаемая валюта баланса")
                if (
                    isinstance(balance, bool)
                    or not isinstance(balance, (int, float))
                    or not math.isfinite(balance)
                    or balance < 0
                ):
                    raise ValueError("Некорректное значение баланса")

                with lock:
                    wallet_balance_state.update({
                        "currency": currency,
                        "balance": float(balance),
                        "received_at": utc_now(),
                    })
                    self.send_json(200, {
                        "ok": True,
                        "wallet_balance": dict(wallet_balance_state),
                    })

            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/bynex-connection":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 2048:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                auth_state = str(payload.get("auth_state", "")).strip()
                allowed_states = {"unknown", "checking", "authenticated", "unauthorized", "no_token", "invalid_token_data", "api_error", "api_unreachable", "unexpected_response"}
                if auth_state and auth_state not in allowed_states:
                    raise ValueError("Некорректное состояние авторизации")
                api_check = payload.get("api_check") is True
                api_status = payload.get("api_status")
                if api_status is not None and (isinstance(api_status, bool) or not isinstance(api_status, int) or not 100 <= api_status <= 599):
                    raise ValueError("Некорректный HTTP-статус")
                if "page_present" in payload and not isinstance(payload["page_present"], bool):
                    raise ValueError("Некорректный признак страницы")
                with lock:
                    bynex_connection_state["page_present"] = payload.get("page_present", True)
                    bynex_connection_state["last_seen_at"] = utc_now()
                    if auth_state:
                        bynex_connection_state["auth_state"] = auth_state
                    if api_check:
                        bynex_connection_state["last_api_check_at"] = utc_now()
                        bynex_connection_state["api_status"] = api_status
                        if payload.get("api_ok") is True and auth_state == "authenticated":
                            bynex_connection_state["last_api_success_at"] = utc_now()
                    self.send_json(200, {"ok": True, "connection": dict(bynex_connection_state)})
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/wallet-assets":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return

            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 8192:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return

                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict) or not isinstance(payload.get("assets"), list):
                    raise ValueError("Ожидался список активов")

                received = {}
                for item in payload["assets"]:
                    if not isinstance(item, dict):
                        raise ValueError("Некорректный актив")
                    currency = str(item.get("currency", "")).upper().strip()
                    balance = item.get("balance")
                    orders_amount = item.get("ordersAmount")
                    if (
                        not re.fullmatch(r"[A-Z0-9]{2,12}", currency)
                        or currency in received
                    ):
                        raise ValueError("Некорректный или повторяющийся код валюты")
                    for value in (balance, orders_amount):
                        if (
                            isinstance(value, bool)
                            or not isinstance(value, (int, float))
                            or not math.isfinite(value)
                            or value < 0
                        ):
                            raise ValueError("Некорректное значение остатка")
                    total = float(balance) + float(orders_amount)
                    if not math.isfinite(total):
                        raise ValueError("Некорректный общий остаток")
                    if total > 0:
                        received[currency] = {
                            "currency": currency,
                            "balance": float(balance),
                            "ordersAmount": float(orders_amount),
                            "total": total,
                        }

                with lock:
                    wallet_assets_state.update({
                        "assets": list(received.values()),
                        "received_at": utc_now(),
                    })
                    self.send_json(200, {
                        "ok": True,
                        "wallet_assets": dict(wallet_assets_state),
                    })

            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            return

        if parsed.path == "/api/external-transfers":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 256 * 1024:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict) or not isinstance(payload.get("records"), list):
                    raise ValueError("Ожидался список records")
                if balance_history is None:
                    raise RuntimeError("История баланса не инициализирована")
                result = balance_history.submit_external_transfers(payload["records"])
                self.send_json(200, {"ok": True, **result})
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            except Exception as error:
                self.send_json(500, {"error": str(error)})
            return

        if parsed.path == "/api/wallet-extended":
            if not wallet_origin_allowed(self.headers.get("Origin"), parsed.path):
                self.send_json(403, {"error": "Origin not allowed"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 64 * 1024:
                    self.send_json(400, {"error": "Некорректный размер запроса"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("Ожидался JSON-объект")
                event_id = payload.get("event_id")
                assets = payload.get("assets")
                if not isinstance(event_id, str) or not event_id.strip():
                    raise ValueError("Некорректный event_id")
                if not isinstance(assets, list):
                    raise ValueError("Ожидался список assets")
                if balance_history is None:
                    raise RuntimeError("Менеджер истории балансов не инициализирован")
                result = balance_history.submit_event(event_id, assets)
                self.send_json(200, {"ok": True, "event_id": result["event_id"], "received_at": result["received_at"]})
            except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            except Exception as error:
                self.send_json(500, {"error": str(error)})
            return

        if parsed.path == "/api/telegram-notifications":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0 or length > 8192:
                    raise ValueError("Некорректный размер запроса")
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                candidate = validate_telegram_notification_settings(payload)
                with lock:
                    atomic_write_json(TELEGRAM_NOTIFICATIONS_FILE, candidate)
                    telegram_notification_settings.clear()
                    telegram_notification_settings.update(candidate)
                try:
                    discard_disabled_order_notifications()
                except Exception as error:
                    print("Order notification cleanup failed: {}".format(type(error).__name__))
                if balance_history is not None:
                    try:
                        balance_history.discard_disabled_notifications()
                    except Exception as error:
                        print("Balance history notification cleanup failed: {}".format(type(error).__name__))
                with lock:
                    self.send_json(200, dict(telegram_notification_settings))
            except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
                self.send_json(400, {"error": str(error)})
            except OSError:
                self.send_json(500, {"error": "Не удалось сохранить настройки Telegram"})
            return

        if parsed.path != "/api/config":
            self.send_error(404, "Not found")
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1024 * 256:
                self.send_json(400, {"error": "Некорректный размер запроса"})
                return
            body = self.rfile.read(length)
            candidate = validate_config(json.loads(body.decode("utf-8")))

            with lock:
                client_revision = candidate["revision"]
                if client_revision != config["revision"]:
                    self.send_json(409, {
                        "error": "Конфигурация уже изменена на другом устройстве",
                        "current": config,
                    })
                    return
                candidate["revision"] = config["revision"] + 1
                atomic_write_json(CONFIG_FILE, candidate)
                config.clear()
                config.update(candidate)
                wake_event.set()
                self.send_json(200, config)

        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
            self.send_json(400, {"error": str(error)})


def main():
    global config, fired_state, monitor_thread, arbitrage_execution_thread
    global admin_settings, arbitrage_execution_store
    global orderbook_upstream_semaphore, diagnostic_journal, diagnostic_event_store
    global DIAGNOSTICS_ROLLING, timing_samples, HTTP_DIAGNOSTICS_MAX_ROUTES
    global EXTENSION_ORIGIN, telegram_notification_settings

    stop_event.clear()
    wake_event.clear()
    arbitrage_execution_wake_event.clear()
    init_arbitrage_history_db()
    global bridge_command_store, bridge_ticket_store
    bridge_command_store = BridgeCommandStore(os.path.join(BASE_DIR, "bridge_commands.db"))
    bridge_ticket_store = BridgeTicketStore()
    try:
        admin_settings, settings_file_exists = load_settings()
        EXTENSION_ORIGIN = resolve_extension_origin(
            admin_settings,
            settings_file_exists,
            os.environ.get("BYNEX_EXTENSION_ORIGIN"),
        )
        if not settings_file_exists:
            admin_settings = save_settings(admin_settings)
        server_settings = admin_settings["server"]
        orderbook_upstream_semaphore = threading.BoundedSemaphore(
            server_settings["orderbook_max_concurrent"]
        )
        DIAGNOSTICS_ROLLING = server_settings["diagnostics_rolling_samples"]
        timing_samples = defaultdict(lambda: deque(maxlen=DIAGNOSTICS_ROLLING))
        HTTP_DIAGNOSTICS_MAX_ROUTES = server_settings["http_diagnostics_max_routes"]
        diagnostic_journal = DiagnosticJournal(
            os.path.join(BASE_DIR, "diagnostics"),
            max_bytes=server_settings["diagnostic_journal_max_mb"] * 1024 * 1024,
            backup_count=server_settings["diagnostic_journal_backup_count"],
        )
        diagnostic_event_store = DiagnosticEventStore(
            journal=diagnostic_journal,
            max_events=server_settings["diagnostic_events_max_count"],
        )
    except ValueError as error:
        print("WARNING: {}. Используются безопасные значения по умолчанию.".format(error))
        admin_settings = DEFAULT_SETTINGS
    arbitrage_execution_store = ArbitrageExecutionStore(
        ARBITRAGE_HISTORY_DB,
        timeout_seconds=get_arbitrage_archive_settings()["sqlite_timeout_seconds"],
    )
    telegram_notification_settings = load_telegram_notification_settings()
    config = validate_config(read_json(CONFIG_FILE, DEFAULT_CONFIG))
    if not os.path.exists(CONFIG_FILE):
        atomic_write_json(CONFIG_FILE, config)

    loaded_state = read_json(STATE_FILE, {})
    if isinstance(loaded_state, dict):
        fired_state = loaded_state

    loaded_orders = read_json(ORDERS_STATE_FILE, {})
    if isinstance(loaded_orders, dict):
        for key in ("initialized", "open", "pending", "closed", "history_records", "progress_notifications", "updated_at"):
            if key in loaded_orders:
                orders_state[key] = loaded_orders[key]
        # Normalize optional fields and migrate legacy maps keyed by order ID.
        for collection_name in ("open", "pending"):
            collection = orders_state.get(collection_name)
            if not isinstance(collection, dict):
                collection = {}
            migrated = {}
            for old_key, item in collection.items():
                if not isinstance(item, dict):
                    continue
                item.setdefault("exchange_name", "Bynex")
                migrated[order_storage_key(item["exchange_name"], item.get("id", old_key))] = item
            orders_state[collection_name] = migrated
        if not isinstance(orders_state.get("closed"), list):
            orders_state["closed"] = []
        if not isinstance(orders_state.get("history_records"), dict):
            orders_state["history_records"] = {}
        if not isinstance(orders_state.get("progress_notifications"), list):
            orders_state["progress_notifications"] = []
        for collection_name in ("closed", "progress_notifications"):
            for item in orders_state[collection_name]:
                if isinstance(item, dict):
                    item.setdefault("exchange_name", "Bynex")

    secrets_data = load_secrets()
    if not secrets_data["telegram_token"] or not secrets_data["chat_id"]:
        print("WARNING: Telegram is not configured. Check secrets.json.")

    global balance_history
    balance_history = BalanceHistory(
        BALANCE_HISTORY_DB, send_telegram_message,
        notification_enabled=balance_history_notification_enabled,
    )
    balance_history.start()

    arbitrage_execution_thread = threading.Thread(
        target=arbitrage_execution_loop, daemon=True
    )
    arbitrage_execution_thread.start()
    monitor_thread = threading.Thread(target=monitor_loop, daemon=True)
    monitor_thread.start()

    server = ThreadingHTTPServer((HOST, PORT), BynexHandler)
    print("BYNEX Monitor server started")
    print("Open http://127.0.0.1:8000/bynex_monitor.html")
    print("GitHub Pages origin:", GITHUB_ORIGIN)
    print("Chrome Extension origin:", EXTENSION_ORIGIN)
    print("API config: POST /api/config без пароля; revision conflict protection включена.")
    print("Bridge config: push по WebSocket; публикация изменений — локальный endpoint setup.py.")
    print("Bridge command channel: WebSocket /api/bridge-ws; queue: /api/bridge-commands (loopback only).")
    print("Административные настройки: setup.py → меню администрирования.")
    print("Диагностика фонового цикла: GET /api/status")
    print("Press Ctrl+C to stop")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping BYNEX Monitor...")
    finally:
        stop_event.set()
        arbitrage_execution_wake_event.set()
        wake_event.set()
        if balance_history is not None:
            balance_history.stop()
        server.server_close()


if __name__ == "__main__":
    main()
