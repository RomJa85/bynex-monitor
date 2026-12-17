"""Durable command queue and minimal RFC 6455 framing for the Bridge channel.

The first transport slice intentionally exposes only diagnostics.ping. No
trading or arbitrary-code command can be enqueued through this module.
"""
import base64
import hashlib
import json
import os
import secrets
import select
import socket
import sqlite3
import threading
from contextlib import closing
import time
import uuid
from datetime import datetime, timezone

PROTOCOL_VERSION = "1.0"
ALLOWED_COMMANDS = {"diagnostics.ping"}
MAX_MESSAGE_BYTES = 64 * 1024
MAX_COMMAND_TTL_SECONDS = 300


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_command(command_type, params):
    if command_type not in ALLOWED_COMMANDS:
        raise ValueError("Unsupported Bridge command type")
    if command_type == "diagnostics.ping" and params not in ({}, None):
        raise ValueError("diagnostics.ping does not accept parameters")
    return {}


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
            connection.commit()

    def enqueue(self, command_type="diagnostics.ping", params=None, ttl_seconds=60):
        params = validate_command(command_type, params)
        if type(ttl_seconds) is not int or not 5 <= ttl_seconds <= MAX_COMMAND_TTL_SECONDS:
            raise ValueError("ttl_seconds must be between 5 and 300")
        now = utc_now()
        command_id = str(uuid.uuid4())
        with self._lock, closing(self._connect()) as connection:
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
            connection.execute("""
                UPDATE bridge_commands
                SET status = 'expired', updated_at = ?
                WHERE expires_at <= ? AND status IN ('queued', 'sent', 'received', 'running')
            """, (utc_now(), now))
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
            else:
                connection.execute("""
                    UPDATE bridge_commands SET status = 'failed',
                        error = ?, completed_at = ?, updated_at = ?
                    WHERE command_id = ? AND status NOT IN ('succeeded', 'failed', 'expired')
                """, (str(reason or "rejected")[:500], now, now, command_id))
            connection.commit()

    def apply_status(self, command_id, status):
        if status != "running":
            raise ValueError("Unsupported command status")
        now = utc_now()
        with self._lock, closing(self._connect()) as connection:
            connection.execute("""
                UPDATE bridge_commands SET status = 'running',
                    started_at = COALESCE(started_at, ?), updated_at = ?
                WHERE command_id = ? AND status IN ('received', 'running')
            """, (now, now, command_id))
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
                "SELECT status, result_json, error FROM bridge_commands WHERE command_id = ?",
                (command_id,),
            ).fetchone()

            if row is None:
                connection.commit()
                return False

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
