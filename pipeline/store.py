# Synopsis: Idempotency store: saves each event's order and its event_id in one SQLite
#           transaction, so a redelivered event is detected and has no second effect.

import sqlite3
import time


# Description: Records each event's effect exactly once, using event_id as the duplicate check.
class IdempotencyStore:
    # Description: Open the database and create the processed_events and orders tables.
    def __init__(self, path: str) -> None:
        self.conn = sqlite3.connect(path, timeout=30)
        # WAL mode: several consumer processes can share the file safely
        self.conn.execute("PRAGMA journal_mode=WAL")
        with self.conn:
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS processed_events ("
                "event_id TEXT PRIMARY KEY, processed_at REAL NOT NULL)"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS orders ("
                "event_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, action TEXT NOT NULL, "
                "amount REAL NOT NULL)"
            )

    # Description: Save the event's order once.
    def record(self, event: dict) -> bool:
        with self.conn:  # one transaction: both rows are saved, or neither
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
                (event["event_id"], time.time()),
            )
            if cur.rowcount == 0:
                return False
            self.conn.execute(
                "INSERT INTO orders (event_id, user_id, action, amount) VALUES (?, ?, ?, ?)",
                (event["event_id"], event["user_id"], event["action"], event["amount"]),
            )
        return True

    # Description: Count the saved orders (tests use it to prove a duplicate had no effect).
    def count_orders(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

    # Description: Close the database connection.
    def close(self) -> None:
        self.conn.close()
