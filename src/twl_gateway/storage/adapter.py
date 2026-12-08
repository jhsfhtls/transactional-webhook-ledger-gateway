"""SQLite WAL storage adapter with ACID serialization and PostgreSQL portability."""

from __future__ import annotations

import sqlite3
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from pathlib import Path
from typing import Protocol

from twl_gateway.shield import ClientPathShield


class DatabaseAdapter(Protocol):
    """Portability contract for transactional relational storage."""

    row_lock_clause: str

    def init_schema(self, ddl_statements: Sequence[str]) -> None: ...
    def write_transaction(self) -> AbstractContextManager[sqlite3.Connection]: ...
    def read_connection(self) -> AbstractContextManager[sqlite3.Connection]: ...
    def close(self) -> None: ...


class SqliteWalAdapter:
    """Thread-safe SQLite WAL adapter using BEGIN IMMEDIATE for write serialization."""

    row_lock_clause: str = ""

    def __init__(
        self,
        db_path: Path,
        *,
        check_path_shield: bool = True,
        repo_root: Path | None = None,
    ) -> None:
        resolved = (
            ClientPathShield.validate_output_path(db_path, repo_root=repo_root)
            if check_path_shield
            else db_path.expanduser().resolve()
        )
        resolved.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = resolved
        self._local = threading.local()
        self._lock = threading.Lock()
        self._connections: list[sqlite3.Connection] = []

    @property
    def db_path(self) -> Path:
        """Return resolved database file path."""
        return self._db_path

    def _get_connection(self) -> sqlite3.Connection:
        conn: sqlite3.Connection | None = getattr(self._local, "conn", None)
        if conn is not None:
            return conn
        with self._lock:
            conn = sqlite3.connect(
                str(self._db_path), timeout=15.0, isolation_level=None, check_same_thread=False
            )
            conn.row_factory = sqlite3.Row
            for pragma in (
                "PRAGMA journal_mode=WAL",
                "PRAGMA synchronous=FULL",
                "PRAGMA foreign_keys=ON",
                "PRAGMA busy_timeout=15000",
            ):
                conn.execute(pragma)
            self._local.conn = conn
            self._connections.append(conn)
        return conn

    def init_schema(self, ddl_statements: Sequence[str]) -> None:
        """Execute schema DDL statements atomically."""
        with self.write_transaction() as conn:
            for stmt in ddl_statements:
                conn.execute(stmt)

    @contextmanager
    def write_transaction(self) -> Iterator[sqlite3.Connection]:
        """Execute statements inside an exclusive BEGIN IMMEDIATE transaction."""
        conn = self._get_connection()
        for attempt in range(12):
            try:
                conn.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if ("locked" in msg or "busy" in msg) and attempt < 11:
                    time.sleep(0.005 * (attempt + 1))
                    continue
                raise
        try:
            yield conn
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        else:
            if conn.in_transaction:
                conn.execute("COMMIT")

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        """Yield thread-local SQLite connection for read queries."""
        yield self._get_connection()

    def close(self) -> None:
        """Close all opened thread-local connections."""
        with self._lock:
            for conn in self._connections:
                conn.close()
            self._connections.clear()
        if hasattr(self._local, "conn"):
            delattr(self._local, "conn")
