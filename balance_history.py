"""Daily BYNEX balance snapshots (Issue #39).

Stores one successful snapshot per calendar day in Europe/Minsk.
A snapshot is taken only from a *new* /api/balance/extended event received
after the scheduled time (10:00 Minsk). Events received before 10:00 are ignored
for that day's snapshot.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, date, time as dt_time, timedelta, timezone
from contextlib import contextmanager, closing
from decimal import Decimal, InvalidOperation
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    MINSK = ZoneInfo("Europe/Minsk")
except Exception:
    MINSK = timezone(timedelta(hours=3), "Europe/Minsk")

NBRB_URL = "https://api.nbrb.by/exrates/rates?onDate={}&periodicity=0"
WARNING_AFTER = timedelta(minutes=10)
NBRB_RETRY_INTERVAL = timedelta(minutes=5)
CLEANUP_INTERVAL = timedelta(hours=1)
NOTIFY_RETRY_INTERVAL = timedelta(minutes=5)


def _decimal(value, field):
    if isinstance(value, bool) or value is None:
        raise ValueError(f"Некорректное значение {field}")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError(f"Некорректное значение {field}")
    if not result.is_finite() or result < 0:
        raise ValueError(f"Некорректное значение {field}")
    return result


def normalize_assets(assets):
    """Normalize and validate the full assets list. Includes zero balances."""
    if not isinstance(assets, list):
        raise ValueError("assets должен быть списком")
    normalized, seen = [], set()
    for item in assets:
        if not isinstance(item, dict):
            raise ValueError("Некорректная запись валюты")
        currency = str(item.get("currency", "")).strip().upper()
        if not currency or len(currency) > 12 or not currency.isalnum() or currency in seen:
            raise ValueError("Некорректный или повторяющийся код валюты")
        seen.add(currency)
        balance = _decimal(item.get("balance"), f"{currency}.balance")
        orders = _decimal(item.get("ordersAmount", 0), f"{currency}.ordersAmount")
        rate_value = item.get("usdRate")
        rate = None if rate_value is None else _decimal(rate_value, f"{currency}.usdRate")
        total = balance + orders
        if currency != "BYN" and total > 0 and (rate is None or rate <= 0):
            raise ValueError(f"Для {currency} отсутствует положительный usdRate")
        normalized.append({
            "currency": currency,
            "balance": str(balance),
            "ordersAmount": str(orders),
            "total": str(total),
            "usdRate": None if rate is None else str(rate),
        })
    if "BYN" not in seen:
        normalized.append({
            "currency": "BYN",
            "balance": "0",
            "ordersAmount": "0",
            "total": "0",
            "usdRate": None,
        })
    return normalized


def calculate_total_byn(assets, nbrb_usd_byn):
    """Calculate total balance in BYN using Decimal.

    BYN total + SUM((balance_i + orders_i) / usdRate_i) * NBRB_USD_BYN.

    BYNEX usdRate is denominated as units of the asset per 1 USD, so
    non-BYN asset totals must be divided by usdRate to obtain USD.
    """
    rate_byn = _decimal(nbrb_usd_byn, "nbrb_usd_byn")
    if rate_byn <= 0:
        raise ValueError("Некорректный курс НБРБ")
    byn_total = Decimal("0")
    usd_total = Decimal("0")
    for item in assets:
        total = Decimal(item["total"])
        if item["currency"] == "BYN":
            byn_total += total
        else:
            usd_rate = item["usdRate"]
            if total > 0 and (usd_rate is None or Decimal(usd_rate) <= 0):
                raise ValueError(f"Для {item['currency']} отсутствует положительный usdRate")
            if usd_rate is not None and total > 0:
                usd_total += total / Decimal(usd_rate)
    return {
        "byn_balance": byn_total,
        "usd_total": usd_total,
        "total_byn": byn_total + usd_total * rate_byn,
    }


def get_nbrb_usd_rate(snapshot_date: str):
    """Fetch official NBRB USD/BYN rate for the given date (YYYY-MM-DD).

    Returns (rate_per_unit, actual_date_str).
    """
    request = urllib.request.Request(
        NBRB_URL.format(snapshot_date),
        headers={"Accept": "application/json", "User-Agent": "BYNEX-Monitor"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        rows = json.loads(response.read().decode("utf-8"))
    for row in rows:
        if row.get("Cur_Abbreviation") == "USD":
            scale = _decimal(row.get("Cur_Scale"), "Cur_Scale")
            official = _decimal(row.get("Cur_OfficialRate"), "Cur_OfficialRate")
            if scale <= 0 or official <= 0:
                break
            effective = str(row.get("Date", ""))[:10]
            return official / scale, effective
    raise RuntimeError("НБРБ не вернул курс USD")


class BalanceHistory:
    def __init__(self, db_path, notify, rate_provider=get_nbrb_usd_rate, clock=None, notification_enabled=None):
        self.db_path = str(db_path)
        self.notify = notify
        self.notification_enabled = notification_enabled or (lambda kind: True)
        self.rate_provider = rate_provider
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.condition = threading.Condition()
        self.stop_flag = False
        self.thread = None
        self._last_nbrb_attempt = None
        self._nbrb_cache = {}  # date_str -> (rate, actual_date)
        self._last_cleanup = None
        self._init_db()

    @contextmanager
    def _connect(self):
        """Yield a configured SQLite connection and always close it.

        sqlite3.Connection's own context manager handles transactions but does
        not close the connection. Explicit closure is required on Windows,
        where an open handle prevents temporary database files from being
        removed after tests or shutdown.
        """
        connection = sqlite3.connect(self.db_path, timeout=30)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA busy_timeout = 30000")
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _init_db(self):
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS events (
                    event_id TEXT PRIMARY KEY,
                    assets_json TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    used INTEGER DEFAULT 0,
                    permanent_error TEXT,
                    error_count INTEGER DEFAULT 0
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS balance_snapshots (
                    snapshot_date TEXT PRIMARY KEY,
                    scheduled_at TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    source_event_id TEXT NOT NULL UNIQUE,
                    nbrb_rate_date TEXT NOT NULL,
                    nbrb_usd_byn TEXT NOT NULL,
                    byn_balance TEXT NOT NULL,
                    usd_total TEXT NOT NULL,
                    total_byn TEXT NOT NULL,
                    assets_json TEXT NOT NULL,
                    notification_sent_at TEXT
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS external_transfers (
                    id INTEGER PRIMARY KEY,
                    type TEXT NOT NULL CHECK(type IN ('in', 'out')),
                    currency TEXT NOT NULL CHECK(currency = 'BYN'),
                    create_date TEXT NOT NULL,
                    amount TEXT NOT NULL,
                    fee TEXT NOT NULL,
                    total_amount TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status = 'DONE'),
                    imported_at TEXT NOT NULL
                )
            """)
            db.execute("CREATE INDEX IF NOT EXISTS idx_external_transfers_date ON external_transfers(create_date)")
            db.execute("""
                CREATE TABLE IF NOT EXISTS balance_task_state (
                    snapshot_date TEXT PRIMARY KEY,
                    scheduled_at TEXT NOT NULL,
                    warning_sent_at TEXT,
                    last_seen_event_id TEXT
                )
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS notification_outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    kind TEXT NOT NULL,
                    snapshot_date TEXT,
                    message TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    sent_at TEXT,
                    attempts INTEGER DEFAULT 0,
                    next_attempt_at TEXT
                )
            """)
            db.commit()

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.stop_flag = False
        self.thread = threading.Thread(target=self._run, name="balance-history", daemon=True)
        self.thread.start()

    def stop(self):
        with self.condition:
            self.stop_flag = True
            self.condition.notify_all()
        if self.thread:
            self.thread.join(timeout=5)

    def submit_event(self, event_id, assets, received_at=None):
        """Accept a new extended balance event. Persists it immediately."""
        if not isinstance(event_id, str) or not event_id.strip() or len(event_id) > 128:
            raise ValueError("Некорректный event_id")
        normalized = normalize_assets(assets)
        received = received_at or self.clock().astimezone(timezone.utc).isoformat()
        assets_json = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))
        with self._connect() as db:
            try:
                db.execute(
                    "INSERT INTO events(event_id, assets_json, received_at) VALUES (?, ?, ?)",
                    (event_id, assets_json, received),
                )
                db.commit()
            except sqlite3.IntegrityError:
                # Duplicate event_id — already stored. Still notify scheduler.
                pass
        with self.condition:
            self.condition.notify_all()
        return {"event_id": event_id, "assets": normalized, "received_at": received}

    def _today(self):
        return self.clock().astimezone(MINSK).date()

    def _schedule_for(self, day):
        return datetime.combine(day, dt_time(10, 0), tzinfo=MINSK)

    def _ensure_task(self, day):
        scheduled = self._schedule_for(day).astimezone(timezone.utc).isoformat()
        with self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO balance_task_state(snapshot_date, scheduled_at) VALUES (?, ?)",
                (day.isoformat(), scheduled),
            )
            db.commit()
            row = db.execute(
                "SELECT * FROM balance_task_state WHERE snapshot_date=?", (day.isoformat(),)
            ).fetchone()
        return dict(row)

    def _already_saved(self, day):
        with self._connect() as db:
            row = db.execute(
                "SELECT 1 FROM balance_snapshots WHERE snapshot_date=?", (day.isoformat(),)
            ).fetchone()
        return row is not None

    def _get_new_event_after(self, after_iso):
        """Return the earliest usable event received strictly after `after_iso`."""
        with self._connect() as db:
            row = db.execute(
                """SELECT event_id, assets_json, received_at FROM events
                   WHERE received_at > ? AND used = 0 AND permanent_error IS NULL
                   ORDER BY received_at ASC LIMIT 1""",
                (after_iso,),
            ).fetchone()
        if not row:
            return None
        return {
            "event_id": row["event_id"],
            "assets": json.loads(row["assets_json"]),
            "received_at": row["received_at"],
        }

    def _mark_permanent_error(self, event_id, reason):
        with self._connect() as db:
            db.execute(
                "UPDATE events SET permanent_error=?, error_count=error_count+1 WHERE event_id=?",
                (str(reason)[:500], event_id),
            )
            db.commit()

    def _enqueue_notification(self, kind, message, snapshot_date=None):
        now = self.clock().astimezone(timezone.utc).isoformat()
        with self._connect() as db:
            # Avoid duplicate pending for same kind+date
            existing = db.execute(
                "SELECT 1 FROM notification_outbox WHERE kind=? AND snapshot_date IS ? AND sent_at IS NULL",
                (kind, snapshot_date),
            ).fetchone()
            if existing:
                return
            db.execute(
                """INSERT INTO notification_outbox(kind, snapshot_date, message, created_at, next_attempt_at)
                   VALUES (?, ?, ?, ?, ?)""",
                (kind, snapshot_date, message, now, now),
            )
            db.commit()

    def discard_disabled_notifications(self):
        now = self.clock().astimezone(timezone.utc)
        for kind in ("snapshot", "warning"):
            if not self.notification_enabled(kind):
                with self._connect() as db:
                    db.execute(
                        "UPDATE notification_outbox SET sent_at=? WHERE kind=? AND sent_at IS NULL",
                        (now.isoformat(), kind),
                    )

    def _process_notification_outbox(self):
        now = self.clock().astimezone(timezone.utc)
        # Re-enabling a category must not deliver a backlog of old events.
        self.discard_disabled_notifications()
        with self._connect() as db:
            rows = db.execute(
                """SELECT * FROM notification_outbox
                   WHERE sent_at IS NULL AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                   ORDER BY id ASC LIMIT 5""",
                (now.isoformat(),),
            ).fetchall()
        for row in rows:
            success = False
            try:
                result = self.notify(row["message"])
                # False (or any falsy non-exception) means delivery failed
                success = result is not False
            except Exception as exc:
                print(f"Balance history notify raised: {type(exc).__name__}")
                success = False
            if success:
                with self._connect() as db:
                    db.execute(
                        "UPDATE notification_outbox SET sent_at=?, attempts=attempts+1 WHERE id=?",
                        (now.isoformat(), row["id"]),
                    )
                    if row["kind"] == "snapshot" and row["snapshot_date"]:
                        db.execute(
                            "UPDATE balance_snapshots SET notification_sent_at=? WHERE snapshot_date=?",
                            (now.isoformat(), row["snapshot_date"]),
                        )
                    db.commit()
            else:
                next_at = (now + NOTIFY_RETRY_INTERVAL).isoformat()
                with self._connect() as db:
                    db.execute(
                        "UPDATE notification_outbox SET attempts=attempts+1, next_attempt_at=? WHERE id=?",
                        (next_at, row["id"]),
                    )
                    db.commit()

    def _cleanup_old_events(self):
        """Safe periodic cleanup. Never touches balance_snapshots."""
        now = self.clock().astimezone(MINSK)
        today = now.date()
        # Keep events for today until end of day; drop older unused or used events
        cutoff = datetime.combine(today, dt_time(0, 0), tzinfo=MINSK).astimezone(timezone.utc).isoformat()
        with self._connect() as db:
            # Delete events from previous days that are either used or have permanent error
            db.execute(
                """DELETE FROM events
                   WHERE received_at < ? AND (used = 1 OR permanent_error IS NOT NULL)""",
                (cutoff,),
            )
            # Also drop very old unused events (older than 2 days) that were never needed
            old_cutoff = (now - timedelta(days=2)).astimezone(timezone.utc).isoformat()
            db.execute(
                "DELETE FROM events WHERE received_at < ? AND used = 0",
                (old_cutoff,),
            )
            db.commit()

    def _mark_event_used(self, event_id):
        with self._connect() as db:
            db.execute("UPDATE events SET used=1 WHERE event_id=?", (event_id,))
            db.commit()

    def _get_nbrb_rate_cached(self, date_str):
        now = self.clock()
        if date_str in self._nbrb_cache:
            return self._nbrb_cache[date_str]
        if self._last_nbrb_attempt and (now - self._last_nbrb_attempt) < NBRB_RETRY_INTERVAL:
            return None
        self._last_nbrb_attempt = now
        try:
            rate, actual_date = self.rate_provider(date_str)
            self._nbrb_cache[date_str] = (rate, actual_date)
            return rate, actual_date
        except Exception:
            return None

    def _save_snapshot(self, day, task, event):
        rate_info = self._get_nbrb_rate_cached(day.isoformat())
        if rate_info is None:
            return False  # temporary: NBRB unavailable, retry later
        rate, rate_date = rate_info
        try:
            result = calculate_total_byn(event["assets"], rate)
        except (ValueError, InvalidOperation) as exc:
            # Permanent data error — mark and skip this event
            self._mark_permanent_error(event["event_id"], exc)
            return False
        received = datetime.fromisoformat(event["received_at"])
        # Persist the snapshot and consume its source event atomically. If the
        # process stops or either write fails, SQLite rolls back both changes.
        with self._connect() as db:
            try:
                db.execute("BEGIN IMMEDIATE")
                db.execute(
                    """INSERT INTO balance_snapshots (
                        snapshot_date, scheduled_at, received_at, source_event_id,
                        nbrb_rate_date, nbrb_usd_byn, byn_balance, usd_total, total_byn,
                        assets_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        day.isoformat(),
                        task["scheduled_at"],
                        event["received_at"],
                        event["event_id"],
                        rate_date,
                        str(rate),
                        str(result["byn_balance"]),
                        str(result["usd_total"]),
                        str(result["total_byn"]),
                        json.dumps(event["assets"], ensure_ascii=False),
                    ),
                )
                updated = db.execute(
                    """UPDATE events SET used=1
                       WHERE event_id=? AND used=0 AND permanent_error IS NULL""",
                    (event["event_id"],),
                )
                if updated.rowcount != 1:
                    raise sqlite3.IntegrityError("Исходное событие уже использовано или отсутствует")
                db.commit()
            except sqlite3.IntegrityError:
                db.rollback()
                return False
            except Exception:
                db.rollback()
                raise
        # Success notification (best-effort, with retry flag)
        self._send_success_notification(day, result, rate, rate_date, received, task)
        return True

    def _send_success_notification(self, day, result, rate, rate_date, received, task):
        minsk_received = received.astimezone(MINSK)
        after_warning = bool(task.get("warning_sent_at"))
        prefix = "✅ История баланса BYNEX сохранена."
        if after_warning:
            prefix = "✅ История баланса BYNEX сохранена (данные получены после предупреждения)."
        message = (
            f"{prefix}\n"
            f"Дата: {day.isoformat()}\n"
            f"Общий баланс: {result['total_byn']:.2f} BYN\n"
            f"Валюта BYN: {result['byn_balance']:.2f}\n"
            f"Остальные активы: {result['usd_total']:.2f} USD\n"
            f"Курс USD НБРБ: {rate}\n"
            f"Дата курса: {rate_date}\n"
            f"Время получения данных: {minsk_received.strftime('%Y-%m-%d %H:%M:%S')} (Минск)"
        )
        # Always enqueue; delivery is retried independently of snapshot persistence
        self._enqueue_notification("snapshot", message, day.isoformat())

    def _send_warning_once(self, day, scheduled_at):
        message = (
            "⚠️ История баланса BYNEX: на сегодня не получены новые данные после "
            "планового времени 10:00. Ожидание продолжается."
        )
        self._enqueue_notification("warning", message, day.isoformat())
        with self._connect() as db:
            db.execute(
                "UPDATE balance_task_state SET warning_sent_at=? WHERE snapshot_date=?",
                (self.clock().astimezone(timezone.utc).isoformat(), day.isoformat()),
            )
            db.commit()

    def submit_external_transfers(self, records):
        """Persist completed external BYN deposits/withdrawals without bank details."""
        if not isinstance(records, list) or len(records) > 1000:
            raise ValueError("Некорректный список внешних операций")
        imported_at = self.clock().astimezone(timezone.utc).isoformat()
        accepted = 0
        with self._connect() as db:
            for item in records:
                if not isinstance(item, dict):
                    continue
                if str(item.get("status", "")).upper() != "DONE":
                    continue
                transfer_type = str(item.get("type", "")).lower()
                currency = str(item.get("currency", "")).upper()
                if transfer_type not in ("in", "out") or currency != "BYN":
                    continue
                try:
                    transfer_id = int(item.get("id"))
                    if transfer_id <= 0:
                        continue
                    created = datetime.fromisoformat(
                        str(item.get("createDate", "")).replace("Z", "+00:00")
                    )
                    if created.tzinfo is None:
                        continue
                    amount = _decimal(item.get("amount"), "amount")
                    fee = _decimal(item.get("fee", 0), "fee")
                    total = _decimal(item.get("totalAmount", item.get("amount")), "totalAmount")
                except (TypeError, ValueError, OverflowError):
                    continue
                if amount <= 0 or total <= 0:
                    continue
                cursor = db.execute(
                    """INSERT OR IGNORE INTO external_transfers
                       (id, type, currency, create_date, amount, fee, total_amount, status, imported_at)
                       VALUES (?, ?, 'BYN', ?, ?, ?, ?, 'DONE', ?)""",
                    (transfer_id, transfer_type, created.astimezone(timezone.utc).isoformat(),
                     str(amount), str(fee), str(total), imported_at),
                )
                accepted += cursor.rowcount
        return {"received": len(records), "inserted": accepted}

    def get_history(self, period="30d"):
        """Return snapshots and flow-adjusted performance for a selected period."""
        periods = {"7d": 7, "30d": 30, "90d": 90, "all": None}
        if period not in periods:
            raise ValueError("Недопустимый период истории")
        now = self.clock().astimezone(timezone.utc)
        cutoff = None if periods[period] is None else (now - timedelta(days=periods[period])).isoformat()
        with self._connect() as db:
            if cutoff:
                baseline = db.execute(
                    "SELECT * FROM balance_snapshots WHERE received_at < ? ORDER BY received_at DESC LIMIT 1",
                    (cutoff,),
                ).fetchone()
                rows = db.execute(
                    "SELECT * FROM balance_snapshots WHERE received_at >= ? ORDER BY received_at ASC",
                    (cutoff,),
                ).fetchall()
                snapshots = ([dict(baseline)] if baseline else []) + [dict(row) for row in rows]
            else:
                snapshots = [dict(row) for row in db.execute(
                    "SELECT * FROM balance_snapshots ORDER BY received_at ASC"
                ).fetchall()]
            if not snapshots:
                return {"period": period, "currency": "BYN", "snapshots": [], "summary": None}
            first_at = snapshots[0]["received_at"]
            last_at = snapshots[-1]["received_at"]
            transfers = [dict(row) for row in db.execute(
                """SELECT id, type, create_date, amount, fee, total_amount
                   FROM external_transfers
                   WHERE create_date > ? AND create_date <= ? ORDER BY create_date ASC""",
                (first_at, last_at),
            ).fetchall()]
        enriched = []
        for index, snapshot in enumerate(snapshots):
            row = {
                "snapshot_date": snapshot["snapshot_date"],
                "received_at": snapshot["received_at"],
                "total_byn": snapshot["total_byn"],
                "byn_balance": snapshot["byn_balance"],
                "usd_total": snapshot["usd_total"],
                "change_byn": None,
                "change_percent": None,
                "deposits_byn": "0",
                "withdrawals_byn": "0",
                "profit_byn": None,
            }
            if index:
                previous = snapshots[index - 1]
                start_at, end_at = previous["received_at"], snapshot["received_at"]
                interval_transfers = [
                    transfer for transfer in transfers
                    if transfer["create_date"] > start_at and transfer["create_date"] <= end_at
                ]
                deposits = sum(
                    (Decimal(t["total_amount"]) for t in interval_transfers if t["type"] == "in"),
                    Decimal("0"),
                )
                withdrawals = sum(
                    (Decimal(t["total_amount"]) for t in interval_transfers if t["type"] == "out"),
                    Decimal("0"),
                )
                change = Decimal(snapshot["total_byn"]) - Decimal(previous["total_byn"])
                previous_total = Decimal(previous["total_byn"])
                row.update({
                    "change_byn": str(change),
                    "change_percent": str((change / previous_total * 100) if previous_total else Decimal("0")),
                    "deposits_byn": str(deposits),
                    "withdrawals_byn": str(withdrawals),
                    "profit_byn": str(change - deposits + withdrawals),
                })
            enriched.append(row)
        visible = enriched[1:] if cutoff and len(enriched) > 1 else enriched
        if len(snapshots) < 2:
            summary = None
        else:
            first_total = Decimal(snapshots[0]["total_byn"])
            last_total = Decimal(snapshots[-1]["total_byn"])
            deposits = sum((Decimal(t["total_amount"]) for t in transfers if t["type"] == "in"), Decimal("0"))
            withdrawals = sum((Decimal(t["total_amount"]) for t in transfers if t["type"] == "out"), Decimal("0"))
            summary = {
                "start_byn": str(first_total),
                "end_byn": str(last_total),
                "deposits_byn": str(deposits),
                "withdrawals_byn": str(withdrawals),
                "profit_byn": str(last_total - first_total - deposits + withdrawals),
                "min_byn": str(min(Decimal(s["total_byn"]) for s in snapshots)),
                "max_byn": str(max(Decimal(s["total_byn"]) for s in snapshots)),
                "from": snapshots[0]["received_at"],
                "to": snapshots[-1]["received_at"],
            }
        return {"period": period, "currency": "BYN", "snapshots": visible, "summary": summary}

    def _process_cycle(self):
        """Process one scheduler cycle. Safe to call from tests."""
        now = self.clock().astimezone(MINSK)
        day = now.date()
        task = self._ensure_task(day)
        saved = False
        if not self._already_saved(day):
            scheduled_dt = datetime.fromisoformat(task["scheduled_at"]).astimezone(timezone.utc)
            now_utc = now.astimezone(timezone.utc)
            if now_utc >= scheduled_dt:
                event = self._get_new_event_after(task["scheduled_at"])
                if event:
                    try:
                        if self._save_snapshot(day, task, event):
                            saved = True
                    except Exception as exc:
                        print(f"Balance history snapshot deferred: {exc}")
                if not saved:
                    elapsed = now_utc - scheduled_dt
                    if elapsed >= WARNING_AFTER and not task.get("warning_sent_at"):
                        try:
                            self._send_warning_once(day, task["scheduled_at"])
                        except Exception as exc:
                            print(f"Balance history warning failed: {exc}")
        try:
            self._process_notification_outbox()
        except Exception as exc:
            print(f"Balance history notification processing failed: {exc}")
        try:
            now_utc = self.clock().astimezone(timezone.utc)
            if self._last_cleanup is None or (now_utc - self._last_cleanup) >= CLEANUP_INTERVAL:
                self._cleanup_old_events()
                self._last_cleanup = now_utc
        except Exception as exc:
            print(f"Balance history cleanup failed: {exc}")
        return saved

    def _run(self):
        while True:
            with self.condition:
                if self.stop_flag:
                    return
            self._process_cycle()
            with self.condition:
                if self.stop_flag:
                    return
                self.condition.wait(timeout=5.0)


# Convenience for tests
def _load_snapshot(db_path, day_iso):
    with closing(sqlite3.connect(db_path)) as db:
        db.row_factory = sqlite3.Row
        row = db.execute(
            "SELECT * FROM balance_snapshots WHERE snapshot_date=?", (day_iso,)
        ).fetchone()
    return dict(row) if row else None
