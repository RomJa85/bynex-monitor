"""Thread-safe in-memory order-book cache with per-pair refresh serialization."""
from copy import deepcopy
import threading
import time


class OrderBookCache:
    """Cache full order books and coalesce concurrent refreshes for each pair."""

    def __init__(self, monotonic=time.monotonic):
        self._monotonic = monotonic
        self._lock = threading.RLock()
        self._entries = {}
        self._pair_locks = {}

    @staticmethod
    def _normalize_pair(pair):
        normalized = str(pair or "").upper().strip()
        if not normalized:
            raise ValueError("Торговая пара не задана")
        return normalized

    def refresh(self, pair, fetch, max_age_seconds=0):
        """Return (book, fetched); max_age_seconds=0 always requests upstream."""
        pair = self._normalize_pair(pair)
        try:
            max_age = float(max_age_seconds)
        except (TypeError, ValueError):
            raise ValueError("Некорректный срок актуальности стакана")
        if max_age < 0:
            raise ValueError("Срок актуальности стакана не может быть отрицательным")

        request_started = self._monotonic()
        with self._lock:
            pair_lock = self._pair_locks.setdefault(pair, threading.Lock())

        with pair_lock:
            with self._lock:
                cached = self._entries.get(pair)
                if cached is not None:
                    age = max(0.0, self._monotonic() - cached["fetched_monotonic"])
                    if (
                        (max_age > 0 and age <= max_age)
                        or (
                            max_age == 0
                            and cached["fetched_monotonic"] >= request_started
                        )
                    ):
                        # A refresh that completed while this caller waited on
                        # the pair lock satisfies the forced refresh request too.
                        return deepcopy(cached["book"]), False

            book = fetch()
            if not isinstance(book, dict) or not book.get("bids") or not book.get("asks"):
                raise ValueError("Стакан пуст или имеет некорректный формат")

            entry = {
                "book": deepcopy(book),
                "fetched_monotonic": self._monotonic(),
            }
            with self._lock:
                self._entries[pair] = entry
            return deepcopy(entry["book"]), True

    def get(self, pair, max_age_seconds=None):
        """Return (book, age_seconds), or (None, None) when missing/stale."""
        pair = self._normalize_pair(pair)
        with self._lock:
            entry = self._entries.get(pair)
            if entry is None:
                return None, None
            age = max(0.0, self._monotonic() - entry["fetched_monotonic"])
            if max_age_seconds is not None and age > float(max_age_seconds):
                return None, age
            return deepcopy(entry["book"]), age

    def snapshot(self, pairs, max_age_seconds=None):
        """Return available cached books in requested pair order."""
        result = []
        for pair in pairs:
            book, _age = self.get(pair, max_age_seconds=max_age_seconds)
            if book is not None:
                result.append({"pair": self._normalize_pair(pair), "book": book})
        return result

    def clear(self):
        with self._lock:
            self._entries.clear()
