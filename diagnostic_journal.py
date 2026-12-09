"""Persistent, bounded JSONL journal for diagnostic events."""
import json
import os
import threading


DEFAULT_MAX_BYTES = 5 * 1024 * 1024
DEFAULT_BACKUP_COUNT = 5


class DiagnosticJournal:
    """Append-only JSONL journal with size-based rotation.

    Files are stored as events.jsonl and events.jsonl.1 ... events.jsonl.N.
    The journal is deliberately best-effort: callers may safely ignore I/O
    failures because diagnostics must never interrupt market monitoring.
    """

    def __init__(self, directory, max_bytes=DEFAULT_MAX_BYTES,
                 backup_count=DEFAULT_BACKUP_COUNT):
        if not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError("max_bytes must be a positive integer")
        if not isinstance(backup_count, int) or backup_count < 0:
            raise ValueError("backup_count must be a non-negative integer")
        self.directory = os.fspath(directory)
        self.path = os.path.join(self.directory, "events.jsonl")
        self.max_bytes = max_bytes
        self.backup_count = backup_count
        self._lock = threading.RLock()
        self.last_error = None

    def _archive_path(self, index):
        return "{}.{}".format(self.path, index)

    def _rotate(self):
        if self.backup_count <= 0:
            try:
                os.remove(self.path)
            except FileNotFoundError:
                pass
            return

        oldest = self._archive_path(self.backup_count)
        try:
            os.remove(oldest)
        except FileNotFoundError:
            pass

        for index in range(self.backup_count - 1, 0, -1):
            source = self._archive_path(index)
            target = self._archive_path(index + 1)
            if os.path.exists(source):
                os.replace(source, target)

        if os.path.exists(self.path):
            os.replace(self.path, self._archive_path(1))

    def append(self, event):
        """Append one sanitized event. Return False rather than raising on I/O."""
        try:
            line = (json.dumps(
                event, ensure_ascii=False, separators=(",", ":"),
                allow_nan=False
            ) + "\n").encode("utf-8")
        except (TypeError, ValueError):
            self.last_error = "serialization_error"
            return False

        with self._lock:
            try:
                os.makedirs(self.directory, exist_ok=True)
                try:
                    current_size = os.path.getsize(self.path)
                except FileNotFoundError:
                    current_size = 0

                if current_size and current_size + len(line) > self.max_bytes:
                    self._rotate()

                with open(self.path, "ab") as output:
                    output.write(line)
                    output.flush()
                self.last_error = None
                return True
            except OSError as error:
                self.last_error = type(error).__name__
                return False

    @staticmethod
    def _read_file(path):
        records = []
        try:
            with open(path, "r", encoding="utf-8") as source:
                for line in source:
                    try:
                        item = json.loads(line)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if isinstance(item, dict) and isinstance(item.get("timestamp"), str):
                        records.append(item)
        except (FileNotFoundError, OSError, UnicodeError):
            pass
        return records

    def load_recent(self, limit=200):
        """Read newest valid records, returned oldest-to-newest for deque restore."""
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            return []

        with self._lock:
            paths = [
                self._archive_path(index)
                for index in range(self.backup_count, 0, -1)
            ]
            paths.append(self.path)
            records = []
            for path in paths:
                records.extend(self._read_file(path))
            return records[-limit:]
