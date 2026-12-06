import unittest
from unittest.mock import patch

import server


class StopAfterCycles:
    def __init__(self):
        self.stopped = False

    def is_set(self):
        return self.stopped

    def set(self):
        self.stopped = True


class WakeAfterCycles:
    def __init__(self, stop_event, cycles):
        self.stop_event = stop_event
        self.cycles = cycles
        self.waits = 0

    def clear(self):
        pass

    def wait(self, timeout=None):
        self.waits += 1
        if self.waits >= self.cycles:
            self.stop_event.set()
        return self.stop_event.is_set()


class OrderbookRecoveryTests(unittest.TestCase):
    def test_one_pair_failure_does_not_block_others_and_recovers(self):
        pairs = ["BTC-USD", "LTC-USDT", "USDT-BYN"]
        test_config = {
            "revision": 1,
            "auto_enabled": True,
            "interval": 2,
            "cards": [
                {
                    "id": str(index),
                    "pair": pair,
                    "bid": {"value": "", "mode": "order"},
                    "ask": {"value": "", "mode": "order"},
                }
                for index, pair in enumerate(pairs, start=1)
            ],
            "arbitrage": {"enabled": False},
        }
        stop_event = StopAfterCycles()
        wake_event = WakeAfterCycles(stop_event, cycles=2)
        calls = {}

        def fake_fetch(pair):
            calls[pair] = calls.get(pair, 0) + 1
            if pair == "BTC-USD" and calls[pair] == 1:
                raise OSError("simulated temporary upstream failure")
            return (
                [{"price": "100"}],
                [{"price": "101"}],
            )

        initial_metrics = {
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

        with (
            patch.object(server, "config", test_config),
            patch.object(server, "stop_event", stop_event),
            patch.object(server, "wake_event", wake_event),
            patch.object(server, "fetch_full_orderbook", side_effect=fake_fetch),
            patch.object(server, "atomic_write_json"),
            patch.dict(server.monitor_metrics, initial_metrics, clear=True),
        ):
            server.monitor_loop()
            # patch.dict restores the original metrics when its context exits.
            # Capture the test run's values before that restoration.
            metrics = dict(server.monitor_metrics)
            metrics["orderbook_pairs"] = {
                pair: dict(state)
                for pair, state in server.monitor_metrics["orderbook_pairs"].items()
            }

        self.assertEqual(metrics["cycles"], 2)
        self.assertEqual(metrics["failed_requests"], 1)
        self.assertEqual(metrics["successful_requests"], 5)

        # The failed pair is attempted again and returns to the healthy state.
        self.assertEqual(calls, {pair: 2 for pair in pairs})
        for pair in pairs:
            with self.subTest(pair=pair):
                state = metrics["orderbook_pairs"][pair]
                self.assertEqual(state["status"], "ok")
                self.assertEqual(state["consecutive_failures"], 0)


if __name__ == "__main__":
    unittest.main()
