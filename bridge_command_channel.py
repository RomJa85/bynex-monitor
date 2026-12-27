"""Durable command queue and minimal RFC 6455 framing for the Bridge channel.

Trading commands are explicitly allow-listed and order-close operations are
deduplicated by (exchange_name, order_id) in SQLite.
"""
import base64
import hashlib
import json
import os
import re
import secrets
import select
import socket
import sqlite3
import threading
from contextlib import closing
import time
import uuid
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone
from order_placement import MIN_BASE_AMOUNT, SUPPORTED_PAIRS, price_precision

PROTOCOL_VERSION = "1.0"
ALLOWED_COMMANDS = {"diagnostics.ping", "orders.cancel", "orders.balance", "orders.place"}
MAX_MESSAGE_BYTES = 64 * 1024
MAX_COMMAND_TTL_SECONDS = 300

# These errors are returned by the wallet bridge before it starts DELETE.
# All other failures remain uncertain because the request may have reached BYNEX.
PRE_DELETE_REJECTION_ERRORS = {
    "auth_token_unavailable",
    "invalid_auth_data",
    "wallet_page_missing",
    "bridge_not_running",
    "command_not_allowed",
    "command_expired",
    "sender_not_allowed",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_command(command_type, params):
    if command_type not in ALLOWED_COMMANDS:
        raise ValueError("Unsupported Bridge command type")
    if command_type == "diagnostics.ping":
        if params not in ({}, None):
            raise ValueError("diagnostics.ping does not accept parameters")
        return {}
    if command_type == "orders.balance":
        if not isinstance(params, dict) or set(params) != {"pair", "source"}:
            raise ValueError("orders.balance requires pair and source")
        pair = str(params.get("pair", "")).upper().strip()
        source = str(params.get("source", "")).strip()
        if pair not in SUPPORTED_PAIRS or source not in ("manual", "arbitrage"):
            raise ValueError("Invalid balance request")
        return {"pair": pair, "source": source}
    if command_type == "orders.place":
        required = {
            "request_id", "exchange_name", "pair", "side", "price",
            "base_amount", "amount_currency", "taker_fee",
            "min_base_amount", "price_decimals", "source"
        }
        if not isinstance(params, dict) or set(params) != required:
            raise ValueError("orders.place parameters are incomplete")
        pair = str(params.get("pair", "")).upper().strip()
        side = str(params.get("side", "")).upper().strip()
        source = str(params.get("source", "")).strip()
        base, quote = pair.split("-", 1) if "-" in pair else ("", "")
        if params.get("exchange_name") != "Bynex" or pair not in SUPPORTED_PAIRS:
            raise ValueError("Unsupported exchange or pair")
        if side not in ("BUY", "SELL") or source not in ("manual", "server_trigger"):
            raise ValueError("Invalid order side or source")
        if params.get("amount_currency") != (quote if side == "BUY" else base):
            raise ValueError("Invalid amount currency")
        request_id = str(params.get("request_id", "")).strip()
        if not request_id or len(request_id) > 128:
            raise ValueError("Invalid request_id")
        try:
            price = Decimal(str(params.get("price")))
            base_amount = Decimal(str(params.get("base_amount")))
            fee = Decimal(str(params.get("taker_fee")))
        except (InvalidOperation, ValueError):
            raise ValueError("Invalid price, amount or fee") from None
        price_decimals = price_precision(pair)
        expected_minimum = MIN_BASE_AMOUNT[base]
        price_text = str(params.get("price", "")).strip()
        if (params.get("price_decimals") != price_decimals or
                str(params.get("min_base_amount")) != format(expected_minimum, "f")):
            raise ValueError("Trading rules do not match the supported pair")
        if (not price.is_finite() or price <= 0 or
                not re.fullmatch(r"\d+(?:\.\d+)?", price_text) or
                len(price_text.partition(".")[2]) > price_decimals):
            raise ValueError("Invalid order price precision")
        if (not base_amount.is_finite() or base_amount <= 0 or
                (base in {"ETH", "LTC", "BTC", "SOL"} and
                 len(str(params.get("base_amount", "")).partition(".")[2]) > 8) or
                not re.fullmatch(r"(?:0|[1-9]\d*)(?:\.\d+)?", str(params.get("base_amount", "")))):
            raise ValueError("Invalid BASE order amount or precision")
        if not fee.is_finite() or fee < 0 or fee >= 1:
            raise ValueError("Invalid taker fee")
        if base_amount < expected_minimum:
            raise ValueError("Order amount is below the pair minimum")
        return {
            "request_id": request_id, "exchange_name": "Bynex",
            "pair": pair, "side": side,
            "price": format(price, "f"), "base_amount": format(base_amount, "f"),
            "amount_currency": params["amount_currency"],
            "taker_fee": format(fee, "f"),
            "min_base_amount": format(expected_minimum, "f"),
            "price_decimals": price_decimals,
            "source": source,
        }
    if not isinstance(params, dict) or set(params) != {
        "exchange_name", "order_id", "source"
    }:
        raise ValueError("orders.cancel requires exchange_name, order_id and source")
    exchange_name = str(params.get("exchange_name", "")).strip()
    order_id = str(params.get("order_id", "")).strip()
    source = str(params.get("source", "")).strip()
    if exchange_name != "Bynex":
        raise ValueError("Unsupported exchange")
    if not order_id or len(order_id) > 80 or not order_id.isdigit():
        raise ValueError("Invalid order_id")
    if source not in ("manual", "monitor_event", "arbitrage"):
        raise ValueError("Invalid close source")
    return {
        "exchange_name": exchange_name,
        "order_id": order_id,
        "source": source,
    }


class BridgeCommandStore:
    """SQLite-backed queue; delivery is at-least-once and IDs are deduplicated."""

    def __init__(self, database_path):
        self.database_path = database_path
        self._lock = threading.RLock()
        self._initialize()

    def _connect(self):
        connection = sqlite3.connect(self.database_path, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def _initialize(self):
        directory = os.path.dirname(os.path.abspath(self.database_path))
        os.makedirs(directory, exist_ok=True)
        with self._lock, closing(self._connect()) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("""
                CREATE TABLE IF NOT EXISTS bridge_commands (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    command_id TEXT NOT NULL UNIQUE,
                    command_type TEXT NOT NULL,
                    params_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    sent_at TEXT,
                    received_at TEXT,
                    started_at TEXT,
                    completed_at TEXT,
                    result_json TEXT,
                    error TEXT,
                    updated_at TEXT NOT NULL
                )
            """)
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_bridge_commands_status_seq "
                "ON bridge_commands(status, seq)"
            )
            connection.execute("""
                CREATE TABLE IF NOT EXISTS bridge_order_close_operations (
                    exchange_name TEXT NOT NULL,
                    order_id TEXT NOT NULL,
                    command_id TEXT NOT NULL UNIQUE,
                    source TEXT NOT NULL,
                    state TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (exchange_name, order_id),
                    FOREIGN KEY (command_id) REFERENCES bridge_commands(command_id)
                )
            """)
            connection.execute(
                "CREATE INDEX IF NOT EXISTS idx_bridge_order_close_state "
                "ON bridge_order_close_operations(state, updated_at)"
            )
            connection.commit()

    def enqueue(self, command_type="diagnostics.ping", params=None, ttl_seconds=60,
                command_id=None, _allow_order_placement=False):
        if command_type not in ("diagnostics.ping", "orders.balance") and not (
                _allow_order_placement and command_type == "orders.place"):
            raise ValueError("Use the dedicated method for trading commands")
        params = validate_command(command_type, params)
        if type(ttl_seconds) is not int or not 5 <= ttl_seconds <= MAX_COMMAND_TTL_SECONDS:
            raise ValueError("ttl_seconds must be between 5 and 300")
        now = utc_now()
        command_id = str(command_id or uuid.uuid4())
        if len(command_id) > 128:
            raise ValueError("Invalid command_id")
        with self._lock, closing(self._connect()) as connection:
            existing = connection.execute(
                "SELECT * FROM bridge_commands WHERE command_id = ?", (command_id,)
            ).fetchone()
            if existing is not None:
                if (existing["command_type"] != command_type or
                        json.loads(existing["params_json"]) != params):
                    raise ValueError("request_id is already used for a different command")
                connection.commit()
                return self._row_to_dict(existing)
            cursor = connection.execute("""
                INSERT INTO bridge_commands (
                    command_id, command_type, params_json, status,
                    created_at, expires_at, updated_at
                ) VALUES (?, ?, ?, 'queued', ?, ?, ?)
            """, (
                command_id, command_type,
                json.dumps(params, separators=(",", ":")),
                now, time.time() + ttl_seconds, now,
            ))
            row = connection.execute(
                "SELECT * FROM bridge_commands WHERE seq = ?", (cursor.lastrowid,)
            ).fetchone()
            connection.commit()
        return self._row_to_dict(row)

    def enqueue_order_placement(self, params, ttl_seconds=300):
        validated = validate_command("orders.place", params)
        return self.enqueue(
            "orders.place", validated, ttl_seconds=ttl_seconds,
            command_id=validated["request_id"], _allow_order_placement=True
        )

    def enqueue_order_balance(self, pair, source="manual", request_id=None,
                               ttl_seconds=60):
        params = validate_command("orders.balance", {
            "pair": pair, "source": source
        })
        return self.enqueue(
            "orders.balance", params, ttl_seconds=ttl_seconds,
            command_id=request_id,
        )

    def enqueue_order_cancel(self, exchange_name, order_id, source, ttl_seconds=300):
        """Create one durable cancel command per order; unresolved operations are reused."""
        params = validate_command("orders.cancel", {
            "exchange_name": exchange_name,
            "order_id": order_id,
            "source": source,
        })
        if type(ttl_seconds) is not int or not 5 <= ttl_seconds <= MAX_COMMAND_TTL_SECONDS:
            raise ValueError("ttl_seconds must be between 5 and 300")

        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute("""
                SELECT command.*,
                    operation.exchange_name AS close_exchange_name,
                    operation.order_id AS close_order_id,
                    operation.source AS close_source,
                    operation.state AS close_state,
                    operation.created_at AS close_created_at,
                    operation.updated_at AS close_updated_at
                FROM bridge_order_close_operations AS operation
                JOIN bridge_commands AS command
                  ON command.command_id = operation.command_id
                WHERE operation.exchange_name = ? AND operation.order_id = ?
            """, (params["exchange_name"], params["order_id"])).fetchone()
            if existing is not None and existing["close_state"] not in ("rejected", "retryable"):
                connection.commit()
                return {
                    "created": False,
                    "operation": {
                        "exchange_name": existing["close_exchange_name"],
                        "order_id": existing["close_order_id"],
                        "command_id": existing["command_id"],
                        "source": existing["close_source"],
                        "state": existing["close_state"],
                        "created_at": existing["close_created_at"],
                        "updated_at": existing["close_updated_at"],
                    },
                    "command": self._row_to_dict(existing),
                }

            command_id = str(uuid.uuid4())
            cursor = connection.execute("""
                INSERT INTO bridge_commands (
                    command_id, command_type, params_json, status,
                    created_at, expires_at, updated_at
                ) VALUES (?, 'orders.cancel', ?, 'queued', ?, ?, ?)
            """, (
                command_id,
                json.dumps(params, separators=(",", ":")),
                now,
                time.time() + ttl_seconds,
                now,
            ))
            if existing is None:
                connection.execute("""
                    INSERT INTO bridge_order_close_operations (
                        exchange_name, order_id, command_id, source, state,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, 'queued', ?, ?)
                """, (
                    params["exchange_name"], params["order_id"], command_id,
                    params["source"], now, now,
                ))
            else:
                # Rejected commands and expired commands with no Bridge ACK are
                # safe to retry for this same order ID. Keep the old command for
                # audit and point the operation at a fresh durable command.
                connection.execute("""
                    UPDATE bridge_order_close_operations
                    SET command_id = ?, source = ?, state = 'queued',
                        created_at = ?, updated_at = ?
                    WHERE exchange_name = ? AND order_id = ?
                      AND state IN ('rejected', 'retryable')
                """, (
                    command_id, params["source"], now, now,
                    params["exchange_name"], params["order_id"],
                ))
            row = connection.execute(
                "SELECT * FROM bridge_commands WHERE seq = ?", (cursor.lastrowid,)
            ).fetchone()
            operation = connection.execute("""
                SELECT * FROM bridge_order_close_operations
                WHERE exchange_name = ? AND order_id = ?
            """, (params["exchange_name"], params["order_id"])).fetchone()
            connection.commit()
        return {
            "created": True,
            "operation": {
                "exchange_name": operation["exchange_name"],
                "order_id": operation["order_id"],
                "command_id": operation["command_id"],
                "source": operation["source"],
                "state": operation["state"],
                "created_at": operation["created_at"],
                "updated_at": operation["updated_at"],
            },
            "command": self._row_to_dict(row),
        }

    def update_order_close_state(self, exchange_name, order_id, state):
        allowed_states = {
            "queued", "running", "awaiting_verification", "uncertain",
            "confirmed", "resolved_other", "rejected", "retryable",
        }
        if state not in allowed_states:
            raise ValueError("Invalid order close operation state")
        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            cursor = connection.execute("""
                UPDATE bridge_order_close_operations
                SET state = ?, updated_at = ?
                WHERE exchange_name = ? AND order_id = ?
                  AND state NOT IN ('confirmed', 'resolved_other')
            """, (state, now, exchange_name, str(order_id)))
            connection.commit()
            return cursor.rowcount == 1

    def _reconcile_pre_delete_rejections(self, connection):
        errors = sorted(PRE_DELETE_REJECTION_ERRORS)
        placeholders = ", ".join("?" for _ in errors)
        connection.execute(f"""
            UPDATE bridge_order_close_operations
            SET state = 'rejected', updated_at = ?
            WHERE state = 'uncertain'
              AND command_id IN (
                  SELECT command_id FROM bridge_commands
                  WHERE command_type = 'orders.cancel'
                    AND status = 'failed'
                    AND error IN ({placeholders})
              )
        """, (utc_now(), *errors))

    def list_order_close_operations(self):
        # Expire stale queued/running commands even while the Bridge is offline.
        self.pending(after_seq=0, limit=1)
        with self._lock, closing(self._connect()) as connection:
            self._reconcile_pre_delete_rejections(connection)
            connection.commit()
            rows = connection.execute("""
                SELECT * FROM bridge_order_close_operations
                ORDER BY updated_at DESC
            """).fetchall()
        return [{
            "exchange_name": row["exchange_name"],
            "order_id": row["order_id"],
            "command_id": row["command_id"],
            "source": row["source"],
            "state": row["state"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        } for row in rows]

    def get_order_close_operation(self, exchange_name, order_id):
        # Keep operation status accurate for API callers when no Bridge socket is connected.
        self.pending(after_seq=0, limit=1)
        with self._lock, closing(self._connect()) as connection:
            self._reconcile_pre_delete_rejections(connection)
            connection.commit()
            row = connection.execute("""
                SELECT * FROM bridge_order_close_operations
                WHERE exchange_name = ? AND order_id = ?
            """, (exchange_name, str(order_id))).fetchone()
        if row is None:
            return None
        return {
            "exchange_name": row["exchange_name"],
            "order_id": row["order_id"],
            "command_id": row["command_id"],
            "source": row["source"],
            "state": row["state"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    @staticmethod
    def _row_to_dict(row):
        if row is None:
            return None
        return {
            "seq": row["seq"],
            "command_id": row["command_id"],
            "command_type": row["command_type"],
            "params": json.loads(row["params_json"]),
            "status": row["status"],
            "created_at": row["created_at"],
            "expires_at": datetime.fromtimestamp(row["expires_at"], timezone.utc).isoformat(),
            "expires_at_epoch": row["expires_at"],
            "attempt": row["attempts"] + 1,
            "received_at": row["received_at"],
            "started_at": row["started_at"],
            "completed_at": row["completed_at"],
            "result": json.loads(row["result_json"]) if row["result_json"] else None,
            "error": row["error"],
        }

    def pending(self, after_seq=0, limit=50):
        if type(after_seq) is not int or after_seq < 0:
            raise ValueError("Invalid command cursor")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Invalid pending command limit")
        now = time.time()
        with self._lock, closing(self._connect()) as connection:
            expired_at = utc_now()
            connection.execute("""
                UPDATE bridge_commands
                SET status = 'expired', updated_at = ?
                WHERE expires_at <= ? AND status IN ('queued', 'sent', 'received', 'running')
            """, (expired_at, now))
            connection.execute("""
                UPDATE bridge_order_close_operations
                SET state = CASE
                    WHEN command_id IN (
                        SELECT command_id FROM bridge_commands
                        WHERE command_type = 'orders.cancel'
                          AND status = 'expired' AND result_json IS NULL
                          AND received_at IS NULL AND started_at IS NULL
                    ) THEN 'retryable'
                    ELSE 'uncertain'
                END,
                updated_at = ?
                WHERE state NOT IN ('confirmed', 'resolved_other', 'rejected')
                  AND command_id IN (
                    SELECT command_id FROM bridge_commands
                    WHERE command_type = 'orders.cancel'
                      AND status = 'expired' AND result_json IS NULL
                )
            """, (expired_at,))
            rows = connection.execute("""
                SELECT * FROM bridge_commands
                WHERE seq > ? AND status IN ('queued', 'sent', 'received', 'running')
                ORDER BY seq LIMIT ?
            """, (after_seq, limit)).fetchall()
            connection.commit()
        return [self._row_to_dict(row) for row in rows]

    def mark_sent(self, command_id):
        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            connection.execute("""
                UPDATE bridge_commands
                SET status = CASE WHEN status = 'queued' THEN 'sent' ELSE status END,
                    attempts = attempts + 1, sent_at = ?, updated_at = ?
                WHERE command_id = ? AND status IN ('queued', 'sent')
            """, (now, now, command_id))
            connection.commit()

    def apply_ack(self, command_id, status, reason=None):
        if status not in ("received", "rejected"):
            raise ValueError("Invalid ACK status")
        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            if status == "received":
                connection.execute("""
                    UPDATE bridge_commands SET status = 'received',
                        received_at = COALESCE(received_at, ?), updated_at = ?
                    WHERE command_id = ? AND status IN ('queued', 'sent', 'received')
                """, (now, now, command_id))
                # A late ACK may arrive after the command TTL elapsed. Preserve
                # the expired status for audit, but revoke retryability: the
                # Bridge did receive the command and its outcome must be checked.
                late_cursor = connection.execute("""
                    UPDATE bridge_commands
                    SET received_at = COALESCE(received_at, ?), updated_at = ?
                    WHERE command_id = ? AND status = 'expired'
                """, (now, now, command_id))
                if late_cursor.rowcount == 1:
                    connection.execute("""
                        UPDATE bridge_order_close_operations
                        SET state = 'uncertain', updated_at = ?
                        WHERE command_id = ?
                          AND state NOT IN ('confirmed', 'resolved_other')
                    """, (now, command_id))
            else:
                cursor = connection.execute("""
                    UPDATE bridge_commands SET status = 'failed',
                        error = ?, completed_at = ?, updated_at = ?
                    WHERE command_id = ? AND status NOT IN ('succeeded', 'failed', 'expired')
                """, (str(reason or "rejected")[:500], now, now, command_id))
                if cursor.rowcount == 1:
                    connection.execute("""
                        UPDATE bridge_order_close_operations
                        SET state = 'rejected', updated_at = ?
                        WHERE command_id = ?
                          AND state NOT IN ('confirmed', 'resolved_other')
                    """, (now, command_id))
                else:
                    # An explicit late rejection ACK proves that the expired
                    # command was rejected before execution; preserve that fact.
                    late_cursor = connection.execute("""
                        UPDATE bridge_commands
                        SET error = ?, completed_at = ?, updated_at = ?
                        WHERE command_id = ? AND status = 'expired'
                          AND result_json IS NULL
                    """, (str(reason or "rejected")[:500], now, now, command_id))
                    if late_cursor.rowcount == 1:
                        connection.execute("""
                            UPDATE bridge_order_close_operations
                            SET state = 'rejected', updated_at = ?
                            WHERE command_id = ?
                              AND state NOT IN ('confirmed', 'resolved_other')
                        """, (now, command_id))
            connection.commit()

    def apply_status(self, command_id, status):
        if status != "running":
            raise ValueError("Unsupported command status")
        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            cursor = connection.execute("""
                UPDATE bridge_commands SET status = 'running',
                    started_at = COALESCE(started_at, ?), updated_at = ?
                WHERE command_id = ? AND status IN ('received', 'running')
            """, (now, now, command_id))
            if cursor.rowcount == 1:
                connection.execute("""
                    UPDATE bridge_order_close_operations
                    SET state = 'running', updated_at = ?
                    WHERE command_id = ?
                      AND state NOT IN ('confirmed', 'resolved_other')
                """, (now, command_id))
            connection.commit()

    def apply_result(self, command_id, status, result=None, error=None):
        if status not in ("succeeded", "failed"):
            raise ValueError("Invalid result status")

        now = utc_now()
        result_json = (
            json.dumps(result, ensure_ascii=False, separators=(",", ":"))
            if result is not None else None
        )
        error_value = str(error)[:1000] if error else None

        with self._lock, closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT status, command_type, result_json, error FROM bridge_commands WHERE command_id = ?",
                (command_id,),
            ).fetchone()

            if row is None:
                connection.commit()
                return False

            if row["status"] == "expired" and row["command_type"] == "orders.cancel":
                saved_result = (
                    json.loads(row["result_json"])
                    if row["result_json"] is not None else None
                )
                if row["result_json"] is not None:
                    identical = saved_result == result and row["error"] == error_value
                    connection.commit()
                    return identical
                cursor = connection.execute("""
                    UPDATE bridge_commands
                    SET result_json = ?, error = ?, completed_at = ?, updated_at = ?
                    WHERE command_id = ? AND status = 'expired'
                """, (result_json, error_value, now, now, command_id))
                if cursor.rowcount == 1:
                    operation_state = "uncertain"
                    if status == "failed" and error_value in PRE_DELETE_REJECTION_ERRORS:
                        operation_state = "rejected"
                    elif status == "succeeded":
                        result_data = result if isinstance(result, dict) else {}
                        operation_state = (
                            "uncertain" if result_data.get("outcome") == "uncertain"
                            else "awaiting_verification"
                        )
                    connection.execute("""
                        UPDATE bridge_order_close_operations
                        SET state = ?, updated_at = ?
                        WHERE command_id = ?
                          AND state NOT IN ('confirmed', 'resolved_other')
                    """, (operation_state, now, command_id))
                connection.commit()
                return cursor.rowcount == 1

            if row["status"] in ("succeeded", "failed", "expired"):
                saved_result = (
                    json.loads(row["result_json"])
                    if row["result_json"] is not None else None
                )
                identical = (
                    row["status"] == status
                    and saved_result == result
                    and row["error"] == error_value
                )
                connection.commit()
                return identical

            cursor = connection.execute("""
                UPDATE bridge_commands SET status = ?, result_json = ?,
                    error = ?, completed_at = ?, updated_at = ?
                WHERE command_id = ?
                  AND status NOT IN ('succeeded', 'failed', 'expired')
            """, (
                status, result_json, error_value, now, now, command_id
            ))
            if cursor.rowcount == 1:
                operation_state = "uncertain"
                if status == "failed" and error_value in PRE_DELETE_REJECTION_ERRORS:
                    operation_state = "rejected"
                elif status == "succeeded":
                    result_data = result if isinstance(result, dict) else {}
                    operation_state = (
                        "uncertain" if result_data.get("outcome") == "uncertain"
                        else "awaiting_verification"
                    )
                connection.execute("""
                    UPDATE bridge_order_close_operations
                    SET state = ?, updated_at = ?
                    WHERE command_id = ?
                      AND state NOT IN ('confirmed', 'resolved_other')
                """, (operation_state, now, command_id))
            connection.commit()
            return cursor.rowcount == 1

    def get(self, command_id):
        with self._lock, closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT * FROM bridge_commands WHERE command_id = ?", (command_id,)
            ).fetchone()
        return self._row_to_dict(row)


class BridgeTicketStore:
    """Short-lived, one-use tickets; ticket material never appears in the URL."""

    def __init__(self, ttl_seconds=30):
        self.ttl_seconds = ttl_seconds
        self._tickets = {}
        self._lock = threading.Lock()

    def issue(self):
        token = secrets.token_urlsafe(32)
        with self._lock:
            self._purge_locked()
            self._tickets[token] = time.time() + self.ttl_seconds
        return token

    def consume(self, token):
        if not isinstance(token, str) or not token:
            return False
        with self._lock:
            self._purge_locked()
            expires = self._tickets.pop(token, None)
        return expires is not None and expires >= time.time()

    def _purge_locked(self):
        now = time.time()
        self._tickets = {
            token: expires for token, expires in self._tickets.items()
            if expires >= now
        }


def websocket_accept_value(client_key):
    digest = hashlib.sha1(
        (client_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")
    ).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_websocket_text(payload):
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(data) > MAX_MESSAGE_BYTES:
        raise ValueError("WebSocket message too large")
    length = len(data)
    if length < 126:
        header = bytes((0x81, length))
    elif length <= 0xFFFF:
        header = bytes((0x81, 126)) + length.to_bytes(2, "big")
    else:
        header = bytes((0x81, 127)) + length.to_bytes(8, "big")
    return header + data


def _recv_exact(sock, length):
    chunks = []
    remaining = length
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("WebSocket peer disconnected")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def receive_websocket_message(sock, timeout=0.5):
    """Return a decoded text message, None on timeout, or raise on close/error."""
    readable, _, _ = select.select([sock], [], [], timeout)
    if not readable:
        return None
    first, second = _recv_exact(sock, 1)[0], _recv_exact(sock, 1)[0]
    fin = bool(first & 0x80)
    opcode = first & 0x0F
    masked = bool(second & 0x80)
    length = second & 0x7F
    if not fin or not masked:
        raise ValueError("Unsupported WebSocket frame")
    if length == 126:
        length = int.from_bytes(_recv_exact(sock, 2), "big")
    elif length == 127:
        length = int.from_bytes(_recv_exact(sock, 8), "big")
    if length > MAX_MESSAGE_BYTES:
        raise ValueError("WebSocket frame too large")
    mask = _recv_exact(sock, 4)
    data = bytearray(_recv_exact(sock, length))
    for index in range(length):
        data[index] ^= mask[index % 4]
    if opcode == 0x8:
        raise ConnectionError("WebSocket close frame")
    if opcode == 0x9:
        return {"_control": "ping", "_data": bytes(data)}
    if opcode == 0xA:
        return {"_control": "pong", "_data": bytes(data)}
    if opcode != 0x1:
        raise ValueError("Only WebSocket text frames are supported")
    return json.loads(data.decode("utf-8"))


def encode_websocket_control(opcode, data=b""):
    if opcode not in (0x8, 0x9, 0xA) or len(data) > 125:
        raise ValueError("Invalid WebSocket control frame")
    return bytes((0x80 | opcode, len(data))) + data
