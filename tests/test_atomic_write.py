import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import server


class AtomicJsonWriteTests(unittest.TestCase):
    def test_concurrent_writes_leave_one_complete_json_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "orders_state.json")
            payloads = [
                {"writer": writer, "sequence": sequence, "values": list(range(20))}
                for writer in range(8)
                for sequence in range(25)
            ]

            with ThreadPoolExecutor(max_workers=12) as executor:
                list(executor.map(
                    lambda payload: server.atomic_write_json(path, payload),
                    payloads,
                ))

            with open(path, "r", encoding="utf-8") as file:
                stored = json.load(file)

            self.assertIn(stored, payloads)
            self.assertEqual(
                [name for name in os.listdir(directory) if name.endswith(".tmp")],
                [],
            )

    def test_temporary_file_is_removed_when_replace_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "orders_state.json")

            with patch.object(server.os, "replace", side_effect=PermissionError("busy")):
                with self.assertRaises(PermissionError):
                    server.atomic_write_json(path, {"closed": []})

            self.assertEqual(os.listdir(directory), [])


if __name__ == "__main__":
    unittest.main()
