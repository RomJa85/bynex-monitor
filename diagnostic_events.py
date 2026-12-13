
from collections import deque
from datetime import datetime, timezone
from threading import Lock
import re
import time
import math


MAX_EVENTS = 200
MAX_MESSAGE_LENGTH = 300
RATE_LIMIT = 10
RATE_WINDOW_SECONDS = 10

ALLOWED_PAIRS = {
    "BTC-USDT", "BTC-BYN", "BTC-USD",
    "LTC-USDT", "LTC-BYN", "LTC-USD",
    "ETH-USDT", "ETH-BYN", "ETH-USD",
    "SOL-USDT", "SOL-BYN", "SOL-USD",
    "USDT-BYN", "USDT-USD",
}

ALLOWED_SOURCES = {"frontend", "backend"}

ALLOWED_STAGES = {
    "queue_wait",
    "backend_request",
    "semaphore_wait",
    "upstream_http",
    "upstream_response_read",
    "upstream_json_parse",
    "response_to_client",
    "response_json_parse",
    "empty_orderbook",
    "retry",
}

ALLOWED_ERROR_TYPES = {
    "timeout",
    "network",
    "http_error",
    "invalid_json",
    "empty_orderbook",
    "upstream_error",
    "client_error",
    "rate_limited",
    "unknown",
}

SECRET_PATTERNS = [
    re.compile(r"(?i)bearer\s+\S+"),
    re.compile(r"(?i)(token|password|cookie|authorization)\s*[:=]\s*\S+"),
    re.compile(r"https?://\S+"),
]


class DiagnosticEventStore:
    def __init__(self, journal=None, max_events=MAX_EVENTS):
        if not isinstance(max_events, int) or isinstance(max_events, bool) or not 1 <= max_events <= 2000:
            raise ValueError("max_events must be an integer from 1 to 2000")
        self.max_events = max_events
        self._journal = journal
        restored = []
        if journal is not None:
            try:
                restored = journal.load_recent(self.max_events)
            except Exception:
                # Восстановление истории не должно мешать запуску монитора.
                restored = []
        self._events = deque(restored, maxlen=self.max_events)
        self._rate_limits = {}
        self._lock = Lock()

    @staticmethod
    def _sanitize_message(message):
        if not isinstance(message, str):
            return "Diagnostic event"

        result = message[:MAX_MESSAGE_LENGTH]

        for pattern in SECRET_PATTERNS:
            result = pattern.sub("[REDACTED]", result)

        return result

    @staticmethod
    def _valid_integer(value, minimum, maximum):
        return (
            isinstance(value, int)
            and not isinstance(value, bool)
            and minimum <= value <= maximum
        )


    def add_event_result(self, event):
        if not isinstance(event, dict):
            return "invalid"

        source = event.get("source")
        pair = event.get("pair")
        stage = event.get("stage")
        error_type = event.get("error_type")

        if not all(
            isinstance(value, str)
            for value in (source, pair, stage, error_type)
        ):
            return "invalid"

        if source not in ALLOWED_SOURCES:
            return "invalid"

        if pair not in ALLOWED_PAIRS:
            return "invalid"

        if stage not in ALLOWED_STAGES:
            return "invalid"

        if error_type not in ALLOWED_ERROR_TYPES:
            return "invalid"

        duration_ms = event.get("duration_ms")
        if duration_ms is not None:
            if (
                not isinstance(duration_ms, (int, float))
                or isinstance(duration_ms, bool)
                or not math.isfinite(duration_ms)
                or not 0 <= duration_ms <= 86_400_000
            ):
                return "invalid"

        attempt = event.get("attempt")
        max_attempts = event.get("max_attempts")

        if (attempt is None) != (max_attempts is None):
            return "invalid"

        if attempt is not None:
            if not self._valid_integer(attempt, 1, 100):
                return "invalid"

            if not self._valid_integer(max_attempts, 1, 100):
                return "invalid"

            if attempt > max_attempts:
                return "invalid"

        now = time.monotonic()
        rate_key = (source, pair)

        with self._lock:
            recent = self._rate_limits.get(rate_key, [])

            recent = [
                timestamp
                for timestamp in recent
                if now - timestamp < RATE_WINDOW_SECONDS
            ]

            if len(recent) >= RATE_LIMIT:
                self._rate_limits[rate_key] = recent
                return "rate_limited"

            recent.append(now)
            self._rate_limits[rate_key] = recent

            record = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "source": source,
                "pair": pair,
                "stage": stage,
                "duration_ms": duration_ms,
                "attempt": attempt,
                "max_attempts": max_attempts,
                "error_type": error_type,
                "message": self._sanitize_message(
                    event.get("message", "")
                ),
            }

            self._events.append(record)
            if self._journal is not None:
                try:
                    self._journal.append(record)
                except Exception:
                    # Дисковая диагностика best-effort: не блокируем мониторинг.
                    pass

        return "accepted"

    def add_event(self, event):
        return self.add_event_result(event) == "accepted"


    def get_events(self, pair=None, limit=MAX_EVENTS):
        if not self._valid_integer(limit, 1, self.max_events):
            limit = self.max_events

        with self._lock:
            events = list(self._events)

        if pair is not None:
            if not isinstance(pair, str) or pair not in ALLOWED_PAIRS:
                return []
            events = [
                event for event in events
                if event["pair"] == pair
            ]

        return events[-limit:][::-1]

    def clear(self):
        with self._lock:
            self._events.clear()
            self._rate_limits.clear()
