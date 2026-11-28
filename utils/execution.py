"""Process exclusion, atomic state writes and durable order intent storage."""
import datetime
import functools
import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path
from zoneinfo import ZoneInfo
from config.settings import Config

_mutex = threading.RLock()
_local = threading.local()


def trading_date():
    return datetime.datetime.now(ZoneInfo('America/New_York')).date().isoformat()


@contextmanager
def execution_lock():
    """OS releases the lock on crash; never delete/replace the lock file."""
    with _mutex:
        if getattr(_local, 'depth', 0):
            _local.depth += 1
            try:
                yield
            finally:
                _local.depth -= 1
            return
        path = Config.DATA_DIR / 'execution.lock'
        with open(path, 'a+b') as handle:
            handle.seek(0, 2)
            if handle.tell() == 0:
                handle.write(b'0')
                handle.flush()
            handle.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            _local.depth = 1
            try:
                yield
            finally:
                _local.depth = 0
                handle.seek(0)
                if os.name == 'nt':
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle, fcntl.LOCK_UN)


def serialized(func):
    @functools.wraps(func)
    def wrapped(*args, **kwargs):
        with execution_lock():
            return func(*args, **kwargs)
    return wrapped


def load_state(path):
    if not Path(path).exists():
        return {}
    with open(path, encoding='utf-8') as handle:
        state = json.load(handle)
    if not isinstance(state, dict):
        raise ValueError('Position state must be an object; refusing to reset it')
    return state


def save_state(path, state):
    path = Path(path)
    fd, tmp = tempfile.mkstemp(prefix=path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(state, handle, indent=2, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


CLIENT_ID_PREFIX = 'tb2-'


def intent_id(symbol, action, episode=None):
    # Same buy ID across stock/ETF strategies and hosts, independent of qty.
    key = f'{trading_date()}:{symbol}:{action}:{episode or ""}'
    return CLIENT_ID_PREFIX + hashlib.sha256(key.encode()).hexdigest()[:40]


def is_own_order(order):
    """True only for orders this release submitted; bracket legs inherit no prefix."""
    return str(order.get('client_order_id') or '').startswith(CLIENT_ID_PREFIX)


class IntentStore:
    def __init__(self, path=None):
        self.path = path or Config.DATA_DIR / 'order_intents.db'
        with self.connect() as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS intents '
                         '(client_id TEXT PRIMARY KEY, payload TEXT NOT NULL, '
                         'status TEXT NOT NULL, response TEXT)')

    def connect(self):
        return sqlite3.connect(self.path, timeout=10)

    def get(self, client_id):
        with self.connect() as conn:
            row = conn.execute('SELECT payload,status,response FROM intents WHERE client_id=?',
                               (client_id,)).fetchone()
        return None if row is None else dict(payload=json.loads(row[0]), status=row[1],
                                            response=json.loads(row[2]) if row[2] else None)

    def prepare(self, client_id, payload):
        with self.connect() as conn:
            conn.execute('INSERT INTO intents VALUES (?,?,?,NULL)',
                         (client_id, json.dumps(payload, allow_nan=False), 'unknown'))

    def record(self, client_id, status, response=None):
        with self.connect() as conn:
            conn.execute('UPDATE intents SET status=?, response=? WHERE client_id=?',
                         (status, json.dumps(response) if response else None, client_id))

    def unresolved(self):
        with self.connect() as conn:
            return [row[0] for row in conn.execute("SELECT client_id FROM intents WHERE status='unknown'")]

    def acknowledged(self):
        with self.connect() as conn:
            return [json.loads(row[0]) for row in conn.execute(
                "SELECT response FROM intents WHERE status='acknowledged' AND response IS NOT NULL")]
