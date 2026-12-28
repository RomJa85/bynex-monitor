"""Persistent SQLite storage for BYNEX arbitrage executions.

This module deliberately contains no exchange/network calls. It stores durable
execution intent and observed facts so the execution controller can reconcile
them safely after a restart.
"""
import json
import math
import os
import sqlite3
import uuid
from decimal import Decimal, InvalidOperation
from contextlib import closing
from datetime import datetime, timezone


ACTIVE_STATES = {
    "created", "preparing_balance", "placing_order", "awaiting_order", "resume_requested",
    "order_open", "waiting_transactions", "cancelling_remainder",
    "reconciling", "paused", "cancel_requested",
}
TERMINAL_STATES = {"succeeded", "failed", "cancelled"}
ALLOWED_STATES = ACTIVE_STATES | TERMINAL_STATES

LEG_STATES = {
    "pending", "placement_intent", "placement_queued", "order_open",
    "partially_filled", "filled", "partially_filled_cancelled",
    "cancel_requested", "cancelled", "paused", "failed",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _decode(value, default=None):
    if value in (None, ""):
        return default
    return json.loads(value)


class ArbitrageExecutionStore:
    """SQLite repository for executions, legs, transactions and state events."""

    def __init__(self, database_path, timeout_seconds=30):
        self.database_path = os.fspath(database_path)
        self.timeout_seconds = max(1, float(timeout_seconds))
        self._initialize()

    def _connect(self):
        connection = sqlite3.connect(
            self.database_path, timeout=self.timeout_seconds
        )
        connection.row_factory = sqlite3.Row
        connection.execute(
            "PRAGMA busy_timeout = {}".format(int(self.timeout_seconds * 1000))
        )
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    def _initialize(self):
        directory = os.path.dirname(os.path.abspath(self.database_path))
        os.makedirs(directory, exist_ok=True)
        with closing(self._connect()) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS arbitrage_executions (
                    execution_id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    state TEXT NOT NULL,
                    result_status TEXT,
                    start_currency TEXT NOT NULL,
                    start_amount TEXT NOT NULL,
                    current_leg INTEGER NOT NULL DEFAULT 0,
                    route_snapshot_json TEXT NOT NULL,
                    forecast_json TEXT NOT NULL,
                    actual_result_json TEXT,
                    stop_reason TEXT,
                    config_snapshot_json TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_arb_exec_state
                    ON arbitrage_executions(state, created_at);

                CREATE INDEX IF NOT EXISTS idx_arb_exec_history
                    ON arbitrage_executions(updated_at DESC, execution_id);

                CREATE TABLE IF NOT EXISTS arbitrage_execution_legs (
                    execution_id TEXT NOT NULL,
                    leg_index INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    pair TEXT NOT NULL,
                    side TEXT NOT NULL,
                    input_currency TEXT NOT NULL,
                    output_currency TEXT NOT NULL,
                    requested_amount TEXT,
                    requested_price TEXT,
                    request_id TEXT UNIQUE,
                    command_id TEXT,
                    order_id TEXT,
                    placed_at TEXT,
                    last_checked_at TEXT,
                    executed_base_amount TEXT NOT NULL DEFAULT '0',
                    received_amount TEXT NOT NULL DEFAULT '0',
                    fees_json TEXT NOT NULL DEFAULT '{}',
                    facts_json TEXT NOT NULL DEFAULT '{}',
                    PRIMARY KEY(execution_id, leg_index),
                    FOREIGN KEY(execution_id)
                        REFERENCES arbitrage_executions(execution_id)
                        ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_arb_exec_leg_order
                    ON arbitrage_execution_legs(order_id);

                CREATE TABLE IF NOT EXISTS arbitrage_execution_transactions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    execution_id TEXT NOT NULL,
                    leg_index INTEGER NOT NULL,
                    exchange_name TEXT NOT NULL,
                    transaction_id TEXT NOT NULL,
                    amount TEXT NOT NULL,
                    price TEXT NOT NULL,
                    fee TEXT,
                    fee_currency TEXT,
                    total_without_fee TEXT,
                    total_with_fee TEXT,
                    raw_json TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    UNIQUE(execution_id, leg_index, exchange_name, transaction_id),
                    FOREIGN KEY(execution_id, leg_index)
                        REFERENCES arbitrage_execution_legs(execution_id, leg_index)
                        ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_arb_exec_tx_leg
                    ON arbitrage_execution_transactions(execution_id, leg_index);

                CREATE TABLE IF NOT EXISTS arbitrage_execution_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    execution_id TEXT NOT NULL,
                    leg_index INTEGER,
                    event_type TEXT NOT NULL,
                    old_state TEXT,
                    new_state TEXT,
                    details_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(execution_id)
                        REFERENCES arbitrage_executions(execution_id)
                        ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_arb_exec_events
                    ON arbitrage_execution_events(execution_id, id);

                CREATE TABLE IF NOT EXISTS arbitrage_execution_notifications (
                    execution_id TEXT NOT NULL,
                    notification_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'queued',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    sent_at TEXT,
                    PRIMARY KEY(execution_id, notification_type),
                    FOREIGN KEY(execution_id)
                        REFERENCES arbitrage_executions(execution_id)
                        ON DELETE CASCADE
                );
            """)
            connection.commit()

    @staticmethod
    def _event(connection, execution_id, event_type, old_state=None,
               new_state=None, leg_index=None, details=None):
        connection.execute("""
            INSERT INTO arbitrage_execution_events (
                execution_id, leg_index, event_type, old_state, new_state,
                details_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            execution_id, leg_index, event_type, old_state, new_state,
            _json(details or {}), utc_now(),
        ))

    def create_execution(self, start_currency, start_amount, route_snapshot,
                         forecast, config_snapshot, execution_id=None):
        currency = str(start_currency or "").strip().upper()
        if not currency or len(currency) > 12:
            raise ValueError("Некорректная стартовая валюта")
        amount = str(start_amount)
        try:
            numeric_amount = float(amount)
        except (TypeError, ValueError):
            raise ValueError("Некорректная стартовая сумма")
        if not numeric_amount > 0 or not numeric_amount < float("inf"):
            raise ValueError("Стартовая сумма должна быть положительной")
        if not isinstance(route_snapshot, (dict, list)):
            raise ValueError("Снимок маршрута должен быть объектом или списком")
        if not isinstance(forecast, dict) or not isinstance(config_snapshot, dict):
            raise ValueError("Прогноз и конфигурация должны быть объектами")
        execution_id = str(execution_id or uuid.uuid4())
        now = utc_now()
        with closing(self._connect()) as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
                active_states = tuple(sorted(ACTIVE_STATES))
                placeholders = ",".join("?" for _ in active_states)
                active = connection.execute(
                    "SELECT execution_id FROM arbitrage_executions "
                    "WHERE state IN ({}) LIMIT 1".format(placeholders),
                    active_states,
                ).fetchone()
                if active is not None:
                    raise ValueError(
                        "Уже существует активная арбитражная цепочка: " +
                        active["execution_id"]
                    )
                connection.execute("""
                    INSERT INTO arbitrage_executions (
                        execution_id, created_at, updated_at, state,
                        start_currency, start_amount, route_snapshot_json,
                        forecast_json, config_snapshot_json
                    ) VALUES (?, ?, ?, 'created', ?, ?, ?, ?, ?)
                """, (
                    execution_id, now, now, currency, amount,
                    _json(route_snapshot), _json(forecast),
                    _json(config_snapshot),
                ))
                self._event(
                    connection, execution_id, "execution_created",
                    new_state="created",
                    details={"start_currency": currency, "start_amount": amount},
                )
                connection.commit()
            except sqlite3.IntegrityError:
                connection.rollback()
                raise ValueError("Execution ID уже существует")
        return self.get_execution(execution_id)

    def add_leg(self, execution_id, leg_index, pair, side, input_currency,
                output_currency, requested_amount=None, requested_price=None,
                facts=None):
        if isinstance(leg_index, bool) or int(leg_index) < 0:
            raise ValueError("Некорректный номер этапа")
        pair = str(pair or "").strip().upper()
        side = str(side or "").strip().upper()
        input_currency = str(input_currency or "").strip().upper()
        output_currency = str(output_currency or "").strip().upper()
        if not pair or side not in ("BUY", "SELL") or not input_currency or not output_currency:
            raise ValueError("Некорректные параметры этапа")
        with closing(self._connect()) as connection:
            execution = connection.execute(
                "SELECT state, forecast_json, start_currency, start_amount FROM arbitrage_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if execution is None:
                raise ValueError("Цепочка не найдена")
            if execution["state"] in TERMINAL_STATES:
                raise ValueError("Нельзя добавлять этап в завершённую цепочку")
            connection.execute("""
                INSERT INTO arbitrage_execution_legs (
                    execution_id, leg_index, state, pair, side,
                    input_currency, output_currency, requested_amount,
                    requested_price, facts_json
                ) VALUES (?, ?, 'pending', ?, ?, ?, ?, ?, ?, ?)
            """, (
                execution_id, int(leg_index), pair, side, input_currency,
                output_currency,
                None if requested_amount is None else str(requested_amount),
                None if requested_price is None else str(requested_price),
                _json(facts or {}),
            ))
            self._event(
                connection, execution_id, "leg_created",
                new_state="pending", leg_index=int(leg_index),
                details={"pair": pair, "side": side},
            )
            connection.execute(
                "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                (utc_now(), execution_id),
            )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def set_execution_state(self, execution_id, new_state, reason=None,
                            current_leg=None, details=None):
        if new_state not in ALLOWED_STATES:
            raise ValueError("Неизвестное состояние исполнения")
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT state FROM arbitrage_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                raise ValueError("Цепочка не найдена")
            old_state = row["state"]
            if old_state in TERMINAL_STATES and new_state != old_state:
                raise ValueError("Нельзя изменить состояние завершённой цепочки")
            if current_leg is None:
                connection.execute("""
                    UPDATE arbitrage_executions
                    SET state = ?, stop_reason = ?, updated_at = ?
                    WHERE execution_id = ?
                """, (new_state, reason, utc_now(), execution_id))
            else:
                connection.execute("""
                    UPDATE arbitrage_executions
                    SET state = ?, stop_reason = ?, current_leg = ?, updated_at = ?
                    WHERE execution_id = ?
                """, (new_state, reason, int(current_leg), utc_now(), execution_id))
            if old_state != new_state or reason:
                self._event(
                    connection, execution_id, "state_changed",
                    old_state=old_state, new_state=new_state,
                    details={"reason": reason, **(details or {})},
                )
            connection.commit()
        return self.get_execution(execution_id)

    def set_leg_state(self, execution_id, leg_index, new_state, facts=None):
        if new_state not in LEG_STATES:
            raise ValueError("Неизвестное состояние этапа")
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT state, facts_json FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            old_state = row["state"]
            authoritative_history_upgrade = (
                old_state == "cancelled"
                and new_state in ("filled", "partially_filled_cancelled")
                and isinstance(facts, dict)
                and isinstance(facts.get("order_history_confirmation"), dict)
            )
            if (
                old_state in ("filled", "cancelled", "failed")
                and new_state != old_state
                and not authoritative_history_upgrade
            ):
                raise ValueError("Нельзя изменить завершённый этап")
            merged_facts = _decode(row["facts_json"], {})
            if facts:
                if not isinstance(facts, dict):
                    raise ValueError("Факты этапа должны быть объектом")
                merged_facts.update(facts)
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET state = ?, facts_json = ?, last_checked_at = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (
                new_state, _json(merged_facts), utc_now(),
                execution_id, int(leg_index),
            ))
            self._event(
                connection, execution_id, "leg_state_changed",
                old_state=old_state, new_state=new_state,
                leg_index=int(leg_index), details=facts or {},
            )
            connection.execute(
                "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                (utc_now(), execution_id),
            )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def update_pending_leg_plan(self, execution_id, leg_index,
                                requested_amount, requested_price, facts=None):
        """Refresh a not-yet-placed leg from the latest market calculation."""
        try:
            amount = Decimal(str(requested_amount))
            price = Decimal(str(requested_price))
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("Некорректные объём или цена обновлённого этапа") from None
        if (
            not amount.is_finite() or amount <= 0
            or not price.is_finite() or price <= 0
        ):
            raise ValueError("Объём и цена обновлённого этапа должны быть положительными")
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT state, request_id, facts_json
                FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            if row["state"] not in ("pending", "paused") or row["request_id"]:
                raise ValueError("Нельзя менять этап после сохранения намерения размещения")
            merged_facts = _decode(row["facts_json"], {})
            if facts:
                if not isinstance(facts, dict):
                    raise ValueError("Факты этапа должны быть объектом")
                merged_facts.update(facts)
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET state = 'pending', requested_amount = ?, requested_price = ?,
                    facts_json = ?, last_checked_at = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (
                str(amount), str(price), _json(merged_facts), utc_now(),
                execution_id, int(leg_index),
            ))
            self._event(
                connection, execution_id, "pending_leg_plan_updated",
                old_state=row["state"], new_state="pending",
                leg_index=int(leg_index),
                details={"requested_amount": str(amount), "requested_price": str(price)},
            )
            connection.execute(
                "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                (utc_now(), execution_id),
            )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def record_placement_intent(self, execution_id, leg_index, request_id,
                                requested_amount, requested_price):
        request_id = str(request_id or "").strip()
        if len(request_id) < 16 or len(request_id) > 128:
            raise ValueError("Некорректный request ID")
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT state, request_id FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            if row["request_id"]:
                if row["request_id"] == request_id:
                    connection.commit()
                    return self.get_leg(execution_id, int(leg_index))
                raise ValueError("Для этапа уже сохранён другой request ID")
            if row["state"] not in ("pending", "paused"):
                raise ValueError("Этап не готов к размещению")
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET state = 'placement_intent', request_id = ?,
                    requested_amount = ?, requested_price = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (
                request_id, str(requested_amount), str(requested_price),
                execution_id, int(leg_index),
            ))
            self._event(
                connection, execution_id, "placement_intent_saved",
                old_state=row["state"], new_state="placement_intent",
                leg_index=int(leg_index), details={"request_id": request_id},
            )
            connection.execute(
                "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                (utc_now(), execution_id),
            )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def attach_placement_result(self, execution_id, leg_index, command_id,
                                order_id=None, command_state="queued"):
        if command_state not in ("queued", "running", "completed", "uncertain", "rejected"):
            raise ValueError("Некорректное состояние команды размещения")
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT state, command_id, order_id FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            if row["order_id"] and order_id and str(row["order_id"]) != str(order_id):
                raise ValueError("Для этапа уже привязан другой BYNEX order ID")
            state = (
                "order_open" if command_state == "completed" and order_id
                else "placement_queued" if command_state in ("queued", "running")
                else "paused"
            )
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET state = ?, command_id = COALESCE(command_id, ?),
                    order_id = COALESCE(order_id, ?), placed_at = COALESCE(placed_at, ?)
                WHERE execution_id = ? AND leg_index = ?
            """, (
                state, command_id, None if order_id is None else str(order_id),
                utc_now() if order_id else None, execution_id, int(leg_index),
            ))
            self._event(
                connection, execution_id, "placement_result",
                old_state=row["state"], new_state=state,
                leg_index=int(leg_index),
                details={"command_id": command_id, "order_id": order_id,
                         "command_state": command_state},
            )
            connection.execute(
                "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                (utc_now(), execution_id),
            )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def record_transactions(self, execution_id, leg_index, transactions,
                            exchange_name="Bynex"):
        if not isinstance(transactions, list):
            raise ValueError("Ожидался список транзакций")
        inserted = 0
        with closing(self._connect()) as connection:
            leg = connection.execute("""
                SELECT order_id, output_currency, requested_amount, state, facts_json
                FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if leg is None:
                raise ValueError("Этап не найден")
            for item in transactions:
                if not isinstance(item, dict):
                    raise ValueError("Некорректная транзакция")
                tx_id = item.get("id", item.get("transactionId", item.get("transaction_id")))
                if tx_id is None or not str(tx_id).strip():
                    raise ValueError("У транзакции отсутствует уникальный ID")
                amount = item.get("amount")
                price = item.get("price")
                if amount is None or price is None:
                    raise ValueError("В транзакции отсутствует сумма или цена")
                try:
                    if (not math.isfinite(float(amount)) or not math.isfinite(float(price))
                            or float(amount) <= 0 or float(price) <= 0):
                        raise ValueError
                except (TypeError, ValueError):
                    raise ValueError("Некорректная сумма или цена транзакции")
                fee = item.get("fee")
                fee_currency = item.get("feeCurrency", item.get("fee_currency"))
                cursor = connection.execute("""
                    INSERT OR IGNORE INTO arbitrage_execution_transactions (
                        execution_id, leg_index, exchange_name, transaction_id,
                        amount, price, fee, fee_currency, total_without_fee,
                        total_with_fee, raw_json, received_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    execution_id, int(leg_index), str(exchange_name),
                    str(tx_id), str(amount), str(price),
                    None if fee is None else str(fee),
                    None if fee_currency is None else str(fee_currency),
                    None if item.get("totalWithoutFee") is None else str(item.get("totalWithoutFee")),
                    None if item.get("totalWithFee") is None else str(item.get("totalWithFee")),
                    _json(item), utc_now(),
                ))
                inserted += max(0, cursor.rowcount)
            filled_rows = connection.execute("""
                SELECT amount FROM arbitrage_execution_transactions
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchall()
            filled_amount = sum(
                (Decimal(str(row["amount"])) for row in filled_rows),
                Decimal("0"),
            )
            try:
                requested_amount = Decimal(str(leg["requested_amount"] or "0"))
            except InvalidOperation:
                requested_amount = Decimal("0")
            is_fully_filled = (
                requested_amount > 0 and filled_amount >= requested_amount
            )
            has_fills = filled_amount > 0
            old_state = leg["state"]
            leg_facts = _decode(leg["facts_json"], {})
            history_confirmation = leg_facts.get("order_history_confirmation") or {}
            if history_confirmation.get("leg_state") == "filled":
                # Do not regress an authoritative BYNEX completed-history
                # status because the transaction endpoint rounds below 100%.
                new_state = "filled"
            elif old_state in (
                "cancel_requested", "partially_filled_cancelled",
                "cancelled", "paused", "failed",
            ):
                new_state = old_state
            elif is_fully_filled:
                new_state = "filled"
            elif has_fills:
                new_state = "partially_filled"
            else:
                new_state = old_state
            checked_at = utc_now()
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET last_checked_at = ?, state = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (
                checked_at, new_state, execution_id, int(leg_index),
            ))
            if inserted or new_state != old_state:
                connection.execute(
                    "UPDATE arbitrage_executions SET updated_at = ? WHERE execution_id = ?",
                    (checked_at, execution_id),
                )
                self._event(
                    connection, execution_id, "transactions_reconciled",
                    old_state=old_state, new_state=new_state,
                    leg_index=int(leg_index),
                    details={"received": len(transactions), "inserted": inserted},
                )
            connection.commit()
        return {"received": len(transactions), "inserted": inserted,
                "transactions": self.get_leg_transactions(execution_id, int(leg_index))}

    def record_transaction_poll(self, execution_id, leg_index, checked_at=None):
        """Persist successful poll freshness without creating a state event per poll."""
        checked_at = checked_at or utc_now()
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT facts_json FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            facts = _decode(row["facts_json"], {})
            facts["last_transactions_poll_at"] = str(checked_at)
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET facts_json = ?, last_checked_at = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (
                _json(facts), str(checked_at), execution_id, int(leg_index),
            ))
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def record_poll_diagnostics(self, execution_id, leg_index, order_id, diagnostics):
        """Persist the latest Bridge poll and emit an event only when its outcome changes."""
        if not isinstance(diagnostics, dict):
            raise ValueError("Диагностика опроса должна быть объектом")
        safe = dict(diagnostics)
        safe["order_id"] = str(order_id)
        safe["recorded_at"] = utc_now()
        # Keep the persisted payload bounded and free of credentials/raw responses.
        safe.pop("token", None)
        safe.pop("authorization", None)
        transactions = safe.get("transactions")
        if isinstance(transactions, list):
            safe["transactions"] = transactions[:50]
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT state, order_id, facts_json, requested_amount
                FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if row is None:
                raise ValueError("Этап не найден")
            if str(row["order_id"] or "") != str(order_id):
                raise ValueError("Диагностика относится к другому ордеру")
            facts = _decode(row["facts_json"], {})
            previous = facts.get("arbitrage_poll_diagnostics") or {}
            requested = Decimal(str(row["requested_amount"] or "0"))
            tx_rows = connection.execute("""
                SELECT transaction_id, amount, price, fee, fee_currency
                FROM arbitrage_execution_transactions
                WHERE execution_id = ? AND leg_index = ?
                ORDER BY id
            """, (execution_id, int(leg_index))).fetchall()
            filled = sum((Decimal(str(item["amount"])) for item in tx_rows), Decimal("0"))
            remaining = max(Decimal("0"), requested - filled)
            safe["requested_amount"] = str(requested)
            safe["filled_amount"] = str(filled)
            safe["remaining_amount"] = str(remaining)
            safe["fill_percent"] = (
                str((filled / requested * Decimal("100")).quantize(Decimal("0.01")))
                if requested > 0 else "0"
            )
            safe["leg_state_after"] = row["state"]
            safe["transaction_summary"] = [{
                "id": item["transaction_id"], "amount": item["amount"],
                "price": item["price"], "fee": item["fee"],
                "fee_currency": item["fee_currency"],
            } for item in tx_rows[:50]]
            previous = facts.get("arbitrage_poll_diagnostics") or {}
            signature_fields = (
                "bridge_state", "exchange_http_status", "server_http_status",
                "transaction_count", "filled_amount", "remaining_amount",
                "leg_state_after", "error", "reason", "transaction_summary",
            )
            signature = {key: safe.get(key) for key in signature_fields}
            previous_signature = previous.get("event_signature")
            safe["event_signature"] = signature
            facts["arbitrage_poll_diagnostics"] = safe
            connection.execute("""
                UPDATE arbitrage_execution_legs
                SET facts_json = ?, last_checked_at = ?
                WHERE execution_id = ? AND leg_index = ?
            """, (_json(facts), safe["recorded_at"], execution_id, int(leg_index)))
            if signature != previous_signature:
                self._event(
                    connection, execution_id, "transaction_poll_diagnostic_changed",
                    old_state=row["state"], new_state=row["state"],
                    leg_index=int(leg_index), details=safe,
                )
            connection.commit()
        return self.get_leg(execution_id, int(leg_index))

    def get_leg_fill_progress(self, execution_id, leg_index):
        """Return durable fill totals and the timestamp of the newest actual fill."""
        with closing(self._connect()) as connection:
            leg = connection.execute("""
                SELECT requested_amount, placed_at, state, facts_json
                FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
            if leg is None:
                raise ValueError("Этап не найден")
            totals = connection.execute("""
                SELECT amount, received_at
                FROM arbitrage_execution_transactions
                WHERE execution_id = ? AND leg_index = ?
                ORDER BY received_at DESC, id DESC
            """, (execution_id, int(leg_index))).fetchall()

        filled_amount = sum(
            (Decimal(str(row["amount"])) for row in totals), Decimal("0")
        )
        requested_amount = Decimal(str(leg["requested_amount"] or "0"))
        leg_facts = _decode(leg["facts_json"], {})
        last_transaction_at = (
            totals[0]["received_at"] if totals else None
        )
        return {
            "execution_id": execution_id,
            "leg_index": int(leg_index),
            "state": leg["state"],
            "requested_amount": str(requested_amount),
            "filled_amount": str(filled_amount),
            "remaining_amount": str(max(Decimal("0"), requested_amount - filled_amount)),
            "has_fills": filled_amount > 0,
            "fully_filled": requested_amount > 0 and filled_amount >= requested_amount,
            "last_transaction_at": last_transaction_at,
            "last_transactions_poll_at": leg_facts.get("last_transactions_poll_at"),
            "activity_reference_at": last_transaction_at or leg["placed_at"],
        }

    def finalize_execution(self, execution_id, succeeded, actual_result,
                           stop_reason=None):
        if not isinstance(actual_result, dict):
            raise ValueError("Фактический результат должен быть объектом")
        state = "succeeded" if succeeded else "failed"
        result_status = "Успех" if succeeded else "Неуспех"
        if succeeded:
            required = (
                "spent_start_amount", "final_start_currency_amount",
                "profit", "profit_currency",
            )
            if any(actual_result.get(key) is None for key in required):
                raise ValueError("Для успеха необходим полный фактический финансовый результат")
        elif actual_result.get("profit") is not None:
            raise ValueError("Для неуспешной цепочки нельзя рассчитывать прибыль/убыток")
        with closing(self._connect()) as connection:
            row = connection.execute(
                "SELECT state, forecast_json, start_currency, start_amount FROM arbitrage_executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            if row is None:
                raise ValueError("Цепочка не найдена")
            if row["state"] in TERMINAL_STATES:
                raise ValueError("Цепочка уже завершена")
            legs = connection.execute("""
                SELECT state FROM arbitrage_execution_legs
                WHERE execution_id = ? ORDER BY leg_index
            """, (execution_id,)).fetchall()
            if succeeded and (not legs or any(
                leg["state"] not in ("filled", "partially_filled_cancelled")
                for leg in legs
            )):
                raise ValueError("Успех возможен только после подтверждения всех этапов")
            connection.execute("""
                UPDATE arbitrage_executions
                SET state = ?, result_status = ?, actual_result_json = ?,
                    stop_reason = ?, updated_at = ?
                WHERE execution_id = ?
            """, (
                state, result_status, _json(actual_result), stop_reason,
                utc_now(), execution_id,
            ))
            self._event(
                connection, execution_id, "execution_finalized",
                old_state=row["state"], new_state=state,
                details={"result_status": result_status,
                         "stop_reason": stop_reason},
            )
            leg_rows = connection.execute("""
                SELECT leg_index, pair, side, requested_price, facts_json
                FROM arbitrage_execution_legs
                WHERE execution_id = ? ORDER BY leg_index
            """, (execution_id,)).fetchall()
            notification_payload = {
                "execution_id": execution_id,
                "state": state,
                "result_status": result_status,
                "start_currency": row["start_currency"],
                "start_amount": row["start_amount"],
                "stop_reason": stop_reason,
                "forecast": _decode(row["forecast_json"], {}),
                "actual_result": actual_result,
                "legs": [{
                    "leg_index": leg["leg_index"],
                    "pair": leg["pair"],
                    "side": leg["side"],
                    "requested_price": leg["requested_price"],
                    "facts": _decode(leg["facts_json"], {}),
                } for leg in leg_rows],
            }
            now = utc_now()
            connection.execute("""
                INSERT OR IGNORE INTO arbitrage_execution_notifications (
                    execution_id, notification_type, payload_json, state,
                    attempts, created_at, updated_at
                ) VALUES (?, 'arbitrage', ?, 'queued', 0, ?, ?)
            """, (execution_id, _json(notification_payload), now, now))
            connection.commit()
        return self.get_execution(execution_id)

    def list_pending_execution_notifications(self, limit=20, retry_after_seconds=30):
        limit = min(100, max(1, int(limit)))
        retry_after_seconds = min(3600, max(1, int(retry_after_seconds)))
        cutoff = datetime.now(timezone.utc).timestamp() - retry_after_seconds
        cutoff_text = datetime.fromtimestamp(cutoff, timezone.utc).isoformat()
        with closing(self._connect()) as connection:
            rows = connection.execute("""
                SELECT * FROM arbitrage_execution_notifications
                WHERE state = 'queued'
                  AND (attempts = 0 OR updated_at <= ?)
                ORDER BY created_at LIMIT ?
            """, (cutoff_text, limit)).fetchall()
        return [{
            **dict(row),
            "payload": _decode(row["payload_json"], {}),
        } for row in rows]

    def mark_execution_notification(self, execution_id, notification_type,
                                    state, error=None):
        if state not in ("sent", "skipped", "queued"):
            raise ValueError("Некорректное состояние уведомления")
        now = utc_now()
        with closing(self._connect()) as connection:
            connection.execute("""
                UPDATE arbitrage_execution_notifications
                SET state = ?, attempts = attempts + 1,
                    last_error = ?, updated_at = ?,
                    sent_at = CASE WHEN ? = 'sent' THEN ? ELSE sent_at END
                WHERE execution_id = ? AND notification_type = ?
            """, (
                state, str(error)[:500] if error else None, now,
                state, now, execution_id, notification_type,
            ))
            connection.commit()
        return True

    def find_leg_by_request_id(self, request_id):
        request_id = str(request_id or "").strip()
        if not request_id:
            return None
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT execution_id, leg_index
                FROM arbitrage_execution_legs
                WHERE request_id = ?
                LIMIT 1
            """, (request_id,)).fetchone()
        if row is None:
            return None
        return {
            "execution_id": row["execution_id"],
            "leg_index": row["leg_index"],
        }

    def find_leg_by_order_id(self, order_id):
        order_id = str(order_id or "").strip()
        if not order_id:
            return None
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT execution_id, leg_index
                FROM arbitrage_execution_legs
                WHERE order_id = ?
                LIMIT 1
            """, (order_id,)).fetchone()
        if row is None:
            return None
        return {
            "execution_id": row["execution_id"],
            "leg_index": row["leg_index"],
        }

    def get_leg_transactions(self, execution_id, leg_index):
        with closing(self._connect()) as connection:
            rows = connection.execute("""
                SELECT transaction_id, amount, price, fee, fee_currency,
                       total_without_fee, total_with_fee, raw_json, received_at
                FROM arbitrage_execution_transactions
                WHERE execution_id = ? AND leg_index = ?
                ORDER BY id
            """, (execution_id, int(leg_index))).fetchall()
        return [{
            **dict(row), "raw": _decode(row["raw_json"], {}),
        } for row in rows]

    def get_leg_actual_output(self, execution_id, leg_index):
        """Calculate received output only from persisted exchange transactions and fees."""
        leg = self.get_leg(execution_id, int(leg_index))
        if leg is None:
            raise ValueError("Этап не найден")
        transactions = self.get_leg_transactions(execution_id, int(leg_index))
        input_currency = str(leg["input_currency"]).upper()
        output_currency = str(leg["output_currency"]).upper()
        side = str(leg["side"]).upper()
        gross_output = Decimal("0")
        net_output = Decimal("0")
        input_spent = Decimal("0")
        fees = {}
        fee_currency_inferences = []

        for transaction in transactions:
            try:
                amount = Decimal(str(transaction["amount"]))
                price = Decimal(str(transaction["price"]))
                fee = Decimal(str(
                    transaction["fee"] if transaction["fee"] is not None else "0"
                ))
            except (InvalidOperation, TypeError, ValueError):
                raise ValueError("Некорректные факты фактической транзакции") from None
            if (
                not amount.is_finite() or amount <= 0
                or not price.is_finite() or price <= 0
                or not fee.is_finite() or fee < 0
            ):
                raise ValueError("Некорректные сумма, цена или комиссия транзакции")

            fee_currency = str(transaction["fee_currency"] or "").upper().strip()

            gross_input = amount if side == "SELL" else amount * price
            gross = amount * price if side == "SELL" else amount
            fee_currency_inferred = False
            if fee > 0 and not fee_currency:
                # BYNEX may omit feeCurrency. The pair determines the quote
                # currency, while transaction totals must independently prove
                # that the fee affects the quote total in the side-specific direction.
                pair_parts = str(leg["pair"] or "").upper().split("-", 1)
                if len(pair_parts) != 2 or not all(pair_parts):
                    raise ValueError("Невозможно определить валюту котировки торговой пары")
                base_currency, quote_currency = pair_parts
                expected_input, expected_output = (
                    (base_currency, quote_currency)
                    if side == "SELL" else (quote_currency, base_currency)
                )
                if (input_currency, output_currency) != (expected_input, expected_output):
                    raise ValueError("Валюты этапа не соответствуют паре и направлению ордера")
                try:
                    total_without_fee = Decimal(str(transaction["total_without_fee"]))
                    total_with_fee = Decimal(str(transaction["total_with_fee"]))
                except (InvalidOperation, TypeError, ValueError):
                    raise ValueError(
                        "BYNEX не предоставил достаточные суммы, чтобы определить валюту комиссии"
                    ) from None
                quote_gross = amount * price
                if (
                    not total_without_fee.is_finite()
                    or not total_with_fee.is_finite()
                    or total_without_fee < 0
                    or total_with_fee < 0
                    or total_without_fee != quote_gross
                    or (
                        total_with_fee - total_without_fee
                        if side == "BUY"
                        else total_without_fee - total_with_fee
                    ) != fee
                ):
                    raise ValueError(
                        "Суммы BYNEX не подтверждают валюту или размер комиссии"
                    )
                fee_currency = quote_currency
                fee_currency_inferred = True

            if fee > 0 and not fee_currency:
                raise ValueError("Для фактической комиссии не указана валюта")
            if fee > 0 and fee_currency not in (input_currency, output_currency):
                raise ValueError("Комиссия списана в третьей валюте; фактический P/L нельзя рассчитать без её оценки")
            actual_input = gross_input + fee if fee_currency == input_currency else gross_input
            net = gross - fee if fee_currency == output_currency else gross
            if net < 0:
                raise ValueError("Комиссия превышает полученный объём")
            input_spent += actual_input
            gross_output += gross
            net_output += net
            if fee > 0:
                fees[fee_currency] = fees.get(fee_currency, Decimal("0")) + fee
                if fee_currency_inferred:
                    fee_currency_inferences.append({
                        "transaction_id": transaction["transaction_id"],
                        "currency": fee_currency,
                        "basis": "pair_quote_and_matching_transaction_totals",
                    })

        return {
            "input_currency": input_currency,
            "output_currency": output_currency,
            "input_spent": str(input_spent),
            "gross_output": str(gross_output),
            "net_output": str(net_output),
            "fees": {currency: str(amount) for currency, amount in fees.items()},
            "fee_currency_inferences": fee_currency_inferences,
            "transaction_count": len(transactions),
        }

    def get_leg(self, execution_id, leg_index):
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT * FROM arbitrage_execution_legs
                WHERE execution_id = ? AND leg_index = ?
            """, (execution_id, int(leg_index))).fetchone()
        if row is None:
            return None
        item = dict(row)
        item["fees"] = _decode(item.pop("fees_json"), {})
        item["facts"] = _decode(item.pop("facts_json"), {})
        return item

    def get_execution(self, execution_id):
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT * FROM arbitrage_executions WHERE execution_id = ?
            """, (execution_id,)).fetchone()
            if row is None:
                return None
            legs = connection.execute("""
                SELECT leg_index FROM arbitrage_execution_legs
                WHERE execution_id = ? ORDER BY leg_index
            """, (execution_id,)).fetchall()
            events = connection.execute("""
                SELECT id, leg_index, event_type, old_state, new_state,
                       details_json, created_at
                FROM arbitrage_execution_events
                WHERE execution_id = ? ORDER BY id
            """, (execution_id,)).fetchall()
        item = dict(row)
        item["route_snapshot"] = _decode(item.pop("route_snapshot_json"), {})
        item["forecast"] = _decode(item.pop("forecast_json"), {})
        item["actual_result"] = _decode(item.pop("actual_result_json"), None)
        item["config_snapshot"] = _decode(item.pop("config_snapshot_json"), {})
        item["legs"] = []
        for leg_row in legs:
            leg = self.get_leg(execution_id, leg_row["leg_index"])
            leg["transactions"] = self.get_leg_transactions(
                execution_id, leg_row["leg_index"]
            )
            item["legs"].append(leg)
        item["events"] = [{
            **dict(event), "details": _decode(event["details_json"], {}),
        } for event in events]
        return item

    def get_active_execution(self):
        placeholders = ",".join("?" for _ in ACTIVE_STATES)
        with closing(self._connect()) as connection:
            row = connection.execute("""
                SELECT execution_id FROM arbitrage_executions
                WHERE state IN ({})
                ORDER BY created_at LIMIT 1
            """.format(placeholders), tuple(sorted(ACTIVE_STATES))).fetchone()
        return None if row is None else self.get_execution(row["execution_id"])

    def force_cancel_execution(self, execution_id, reason="force_cancelled_by_user"):
        """Finalize only a chain that provably has no placed or executed leg."""
        if reason != "force_cancelled_by_user":
            raise ValueError("Некорректная причина принудительного завершения")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("""
                SELECT state FROM arbitrage_executions WHERE execution_id = ?
            """, (execution_id,)).fetchone()
            if row is None:
                raise ValueError("Цепочка не найдена")
            if row["state"] in TERMINAL_STATES:
                raise ValueError("Цепочка уже завершена")
            legs = connection.execute("""
                SELECT leg_index, state, request_id, command_id, order_id,
                       placed_at, executed_base_amount, received_amount
                FROM arbitrage_execution_legs
                WHERE execution_id = ? ORDER BY leg_index
            """, (execution_id,)).fetchall()
            if not legs:
                raise ValueError("Нельзя завершить цепочку без сохранённых этапов")
            for leg in legs:
                if (
                    leg["state"] != "pending"
                    or leg["request_id"] is not None
                    or leg["command_id"] is not None
                    or leg["order_id"] is not None
                    or leg["placed_at"] is not None
                    or Decimal(str(leg["executed_base_amount"] or "0")) != 0
                    or Decimal(str(leg["received_amount"] or "0")) != 0
                ):
                    raise ValueError(
                        "Принудительное завершение запрещено: этап {} имеет "
                        "намерение размещения, ордер или исполнение".format(
                            leg["leg_index"] + 1
                        )
                    )
            transactions = connection.execute("""
                SELECT COUNT(*) AS total
                FROM arbitrage_execution_transactions
                WHERE execution_id = ?
            """, (execution_id,)).fetchone()["total"]
            if transactions:
                raise ValueError(
                    "Принудительное завершение запрещено: найдены транзакции"
                )
            now = utc_now()
            actual_result = {
                "profit": None,
                "force_cancelled": True,
                "profit_not_calculated": True,
            }
            connection.execute("""
                UPDATE arbitrage_executions
                SET state = 'cancelled',
                    result_status = 'Отменена принудительно',
                    actual_result_json = ?,
                    stop_reason = ?,
                    updated_at = ?
                WHERE execution_id = ?
            """, (_json(actual_result), reason, now, execution_id))
            self._event(
                connection, execution_id, "execution_force_cancelled",
                old_state=row["state"], new_state="cancelled",
                details={"reason": reason, "trading_actions_confirmed_absent": True},
            )
            connection.commit()
        return self.get_execution(execution_id)

    def list_history(self, limit=100):
        if isinstance(limit, bool) or not 1 <= int(limit) <= 1000:
            raise ValueError("Лимит истории должен быть от 1 до 1000")
        with closing(self._connect()) as connection:
            rows = connection.execute("""
                SELECT execution_id, created_at, updated_at, state, result_status,
                       start_currency, start_amount, actual_result_json,
                       stop_reason, current_leg
                FROM arbitrage_executions
                WHERE state IN ('succeeded', 'failed', 'cancelled')
                ORDER BY created_at DESC, execution_id DESC LIMIT ?
            """, (int(limit),)).fetchall()
        return [{
            **dict(row),
            "actual_result": _decode(row["actual_result_json"], None),
        } for row in rows]
