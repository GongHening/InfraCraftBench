# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""What the controller must still know after a crash: its rollouts and the events they caused."""
import json
import sqlite3
import threading

from bramble_loader.manifest import canonical


class Ledger:
    """A method that changes something returns only after its transaction is on disk."""

    def __init__(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.db = sqlite3.connect(directory / 'controller.sqlite', check_same_thread=False)
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS rollouts(seq INTEGER PRIMARY KEY, body);
            CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, id UNIQUE, body, delivered);
        ''')

    def rollouts(self):
        """Sequence number and last state of every accepted rollout, in order of creation."""
        with self.lock:
            rows = self.db.execute('SELECT seq, body FROM rollouts ORDER BY seq').fetchall()
        return [(seq, json.loads(body)) for seq, body in rows]

    def undelivered(self):
        with self.lock:
            return self.db.execute('SELECT id, body FROM events WHERE NOT delivered ORDER BY seq').fetchall()

    def commit(self, events, seq=None, rollout=None):
        """Stores events in one transaction with the state of the rollout that caused them.

        Returns those events that are new. An event stays on record after its delivery, so that a node that
        reports the same incident again does not cause a second one."""
        with self.lock, self.db:
            if seq is not None:
                self.db.execute('INSERT OR REPLACE INTO rollouts VALUES(?,?)', (seq, canonical(rollout)))
            new = [(ident, body) for ident, body in events
                   if not self.db.execute('SELECT 1 FROM events WHERE id=?', (ident,)).fetchone()]
            self.db.executemany('INSERT INTO events(id, body, delivered) VALUES(?,?,0)', new)
        return new

    def delivered(self, ident):
        with self.lock, self.db:
            self.db.execute('UPDATE events SET delivered=1 WHERE id=?', (ident,))
