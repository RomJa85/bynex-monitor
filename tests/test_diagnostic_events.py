
import unittest

from unittest.mock import patch

from diagnostic_events import (
    ALLOWED_PAIRS,
    DiagnosticEventStore,
    MAX_EVENTS,
    RATE_LIMIT,
)


def make_event(**overrides):
    event = {
        "source": "backend",
        "pair": "LTC-USDT",
        "stage": "upstream_http",
        "duration_ms": 1200,
        "attempt": 1,
        "max_attempts": 3,
        "error_type": "timeout",
        "message": "Request timed out",
    }
    event.update(overrides)
    return event


class DiagnosticEventStoreTests(unittest.TestCase):

    def setUp(self):
        self.store = DiagnosticEventStore()

    def test_valid_event_is_saved(self):
        self.assertTrue(self.store.add_event(make_event()))

        events = self.store.get_events()

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["pair"], "LTC-USDT")
        self.assertEqual(events[0]["source"], "backend")
        self.assertEqual(events[0]["error_type"], "timeout")
        self.assertIn("timestamp", events[0])

    def test_invalid_pair_is_rejected(self):
        self.assertFalse(
            self.store.add_event(make_event(pair="UNKNOWN-PAIR"))
        )
        self.assertEqual(self.store.get_events(), [])

    def test_non_string_fields_are_rejected(self):
        invalid_events = [
            make_event(source=[]),
            make_event(pair=[]),
            make_event(stage={}),
            make_event(error_type=[]),
        ]

        for event in invalid_events:
            with self.subTest(event=event):
                self.assertFalse(self.store.add_event(event))

        self.assertEqual(self.store.get_events(), [])

    def test_non_string_pair_filter_returns_empty_list(self):
        self.assertEqual(self.store.get_events(pair=[]), [])
        self.assertEqual(self.store.get_events(pair={}), [])

    def test_invalid_stage_is_rejected(self):
        self.assertFalse(
            self.store.add_event(make_event(stage="unknown_stage"))
        )

    def test_invalid_error_type_is_rejected(self):
        self.assertFalse(
            self.store.add_event(make_event(error_type="secret"))
        )

    def test_invalid_attempt_is_rejected(self):
        self.assertFalse(
            self.store.add_event(make_event(attempt=4, max_attempts=3))
        )

    def test_invalid_duration_is_rejected(self):
        self.assertFalse(
            self.store.add_event(make_event(duration_ms=-1))
        )

    def test_secret_data_is_sanitized(self):
        self.store.add_event(
            make_event(
                message=(
                    "Bearer abc123 token=xyz "
                    "https://example.com/private"
                )
            )
        )

        message = self.store.get_events()[0]["message"]

        self.assertNotIn("abc123", message)
        self.assertNotIn("xyz", message)
        self.assertNotIn("example.com", message)
        self.assertIn("[REDACTED]", message)

    def test_message_length_is_limited(self):
        self.store.add_event(make_event(message="X" * 500))

        message = self.store.get_events()[0]["message"]

        self.assertLessEqual(len(message), 300)

    def test_event_buffer_is_limited_to_200(self):
        pairs = sorted(ALLOWED_PAIRS)

        # Между событиями проходит 11 секунд,
        # поэтому ограничение частоты не мешает проверке буфера.
        with patch(
            "diagnostic_events.time.monotonic",
            side_effect=(index * 11 for index in range(MAX_EVENTS + 1))
        ):
            for index in range(MAX_EVENTS + 1):
                pair = pairs[index % len(pairs)]
                source = "backend" if index % 2 == 0 else "frontend"

                self.assertTrue(
                    self.store.add_event(
                        make_event(pair=pair, source=source)
                    )
                )

        events = self.store.get_events()

        self.assertEqual(len(events), MAX_EVENTS)

    def test_events_can_be_filtered_by_pair(self):
        self.store.add_event(make_event(pair="LTC-USDT"))
        self.store.add_event(make_event(pair="BTC-USDT"))

        events = self.store.get_events(pair="BTC-USDT")

        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["pair"], "BTC-USDT")

    def test_events_are_returned_newest_first(self):
        self.store.add_event(make_event(message="First"))
        self.store.add_event(make_event(message="Second"))

        events = self.store.get_events()

        self.assertEqual(events[0]["message"], "Second")
        self.assertEqual(events[1]["message"], "First")

    def test_rate_limit_is_applied_per_pair_and_source(self):
        for _ in range(RATE_LIMIT):
            self.assertTrue(self.store.add_event(make_event()))

        self.assertFalse(self.store.add_event(make_event()))

        # Другая пара имеет независимый лимит.
        self.assertTrue(
            self.store.add_event(make_event(pair="BTC-USDT"))
        )

        # Другой источник также имеет независимый лимит.
        self.assertTrue(
            self.store.add_event(
                make_event(source="frontend")
            )
        )

    def test_clear_removes_events_and_rate_limits(self):
        for _ in range(RATE_LIMIT):
            self.store.add_event(make_event())

        self.store.clear()

        self.assertEqual(self.store.get_events(), [])
        self.assertTrue(self.store.add_event(make_event()))

    def test_add_event_result_returns_accepted(self):
        result = self.store.add_event_result(make_event())
        self.assertEqual(result, "accepted")

    def test_add_event_result_returns_invalid(self):
        event = make_event(pair="INVALID-PAIR")

        result = self.store.add_event_result(event)
        self.assertEqual(result, "invalid")

    def test_add_event_result_returns_rate_limited(self):
        with patch("diagnostic_events.RATE_LIMIT", 1):
            self.assertEqual(
                self.store.add_event_result(make_event()),
                "accepted",
            )
            self.assertEqual(
                self.store.add_event_result(make_event()),
                "rate_limited",
            )

    def test_non_finite_duration_is_rejected(self):
        for duration in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(duration=duration):
                event = make_event(duration_ms=duration)
                self.assertFalse(self.store.add_event(event))

    def test_attempt_and_max_attempts_must_be_provided_together(self):
        self.assertFalse(
            self.store.add_event(
                make_event(attempt=1, max_attempts=None)
            )
        )
        self.assertFalse(
            self.store.add_event(
                make_event(attempt=None, max_attempts=3)
            )
        )

    def test_custom_event_capacity_is_respected(self):
        store = DiagnosticEventStore(max_events=2)
        for _ in range(3):
            self.assertTrue(store.add_event(make_event()))
        self.assertEqual(store.max_events, 2)
        self.assertEqual(len(store.get_events()), 2)

if __name__ == "__main__":
    unittest.main()
