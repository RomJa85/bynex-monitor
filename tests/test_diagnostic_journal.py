import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

from diagnostic_journal import DiagnosticJournal
from diagnostic_events import DiagnosticEventStore


def event(index):
    return {
        "timestamp": "2026-12-08T00:00:{:02d}+00:00".format(index % 60),
        "source": "backend",
        "pair": "LTC-USDT",
        "stage": "upstream_http",
        "duration_ms": index,
        "attempt": 1,
        "max_attempts": 1,
        "error_type": "timeout",
        "message": "test event {}".format(index),
    }


class DiagnosticJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.journal = DiagnosticJournal(self.temp.name, max_bytes=4096, backup_count=3)

    def test_appends_one_valid_json_object_per_line(self):
        self.assertTrue(self.journal.append(event(1)))
        self.assertTrue(self.journal.append(event(2)))
        with open(self.journal.path, encoding="utf-8") as source:
            lines = source.read().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertEqual([json.loads(line)["duration_ms"] for line in lines], [1, 2])

    def test_restores_newest_records_across_rotated_files(self):
        journal = DiagnosticJournal(self.temp.name, max_bytes=500, backup_count=3)
        for index in range(12):
            self.assertTrue(journal.append(event(index)))
        restored = journal.load_recent(5)
        self.assertEqual(len(restored), 5)
        self.assertEqual(
            [item["duration_ms"] for item in restored],
            list(range(7, 12))
        )

    def test_rotation_keeps_configured_number_of_archives(self):
        for index in range(20):
            self.journal.append(event(index))
        archives = [
            path for path in os.listdir(self.temp.name)
            if path.startswith("events.jsonl.")
        ]
        self.assertLessEqual(len(archives), 3)
        self.assertTrue(os.path.exists(self.journal.path))

    def test_corrupt_lines_are_skipped(self):
        with open(self.journal.path, "wb") as output:
            output.write(b'not-json\n')
            output.write((json.dumps(event(3)) + "\n").encode("utf-8"))
            output.write(b'{"timestamp":\n')
        restored = self.journal.load_recent(10)
        self.assertEqual(len(restored), 1)
        self.assertEqual(restored[0]["duration_ms"], 3)

    def test_io_failure_is_reported_without_raising(self):
        with patch("diagnostic_journal.os.makedirs", side_effect=OSError("disk unavailable")):
            self.assertFalse(self.journal.append(event(1)))
        self.assertEqual(self.journal.last_error, "OSError")

    def test_invalid_json_value_is_rejected(self):
        bad = event(1)
        bad["duration_ms"] = float("nan")
        self.assertFalse(self.journal.append(bad))
        self.assertEqual(self.journal.last_error, "serialization_error")

    def test_concurrent_appends_produce_complete_jsonl(self):
        threads = [
            threading.Thread(target=lambda start=i: [
                self.journal.append(event(start * 10 + offset))
                for offset in range(10)
            ])
            for i in range(4)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        # Read the active file and every archive; every retained line must parse.
        for name in os.listdir(self.temp.name):
            path = os.path.join(self.temp.name, name)
            with open(path, encoding="utf-8") as source:
                for line in source:
                    self.assertIsInstance(json.loads(line), dict)


    def test_event_store_persists_and_restores_accepted_events(self):
        store = DiagnosticEventStore(journal=self.journal)
        payload = {
            "source": "backend",
            "pair": "LTC-USDT",
            "stage": "upstream_http",
            "duration_ms": 123,
            "attempt": 1,
            "max_attempts": 1,
            "error_type": "timeout",
            "message": "persistent event",
        }
        self.assertTrue(store.add_event(payload))
        restored = DiagnosticEventStore(journal=self.journal)
        self.assertEqual(len(restored.get_events()), 1)
        self.assertEqual(restored.get_events()[0]["message"], "persistent event")

    def test_journal_failure_does_not_reject_event(self):
        class FailingJournal:
            def append(self, record):
                return False
            def load_recent(self, limit):
                return []
        store = DiagnosticEventStore(journal=FailingJournal())
        payload = {
            "source": "backend",
            "pair": "LTC-USDT",
            "stage": "upstream_http",
            "duration_ms": 123,
            "attempt": 1,
            "max_attempts": 1,
            "error_type": "timeout",
            "message": "memory fallback",
        }
        self.assertTrue(store.add_event(payload))
        self.assertEqual(len(store.get_events()), 1)


if __name__ == "__main__":
    unittest.main()
