from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Generator

    from pfeed.io.sql_io import SqlTable

import datetime
import os
import pathlib
import sqlite3
from contextlib import contextmanager
from urllib.parse import parse_qs, urlsplit
from urllib.request import url2pathname

from pfeed.io.sql_io import SqlIO, SqlType


class SQLiteIO(SqlIO):
    """A SqlIO on a SQLite database file, via the standard library's sqlite3."""

    placeholder = "?"

    def __init__(self, database: str | os.PathLike[str]):
        """
        Args:
            database: the SQLite database file, e.g.
                - '/path/to/app.db' or Path('/path/to/app.db')
                - 'app.db': relative to the current directory
                - 'file:/path/to/app.db?mode=ro': a SQLite URI, to pass URI options (here: read-only)
                ':memory:' isn't supported, since each transaction opens a new connection.
        """
        self._uri = self._to_uri(database)
        parts = urlsplit(self._uri)
        mode = parse_qs(parts.query).get("mode", ["rwc"])[-1]
        self._read_only = mode == "ro"
        # only the default mode 'rwc' creates the database file, but SQLite never creates its directory
        # url2pathname: the URI's path as a local path, e.g. '/C:/db/app.db' -> 'C:\db\app.db' on Windows
        self._directory = (
            os.path.dirname(url2pathname(parts.path)) if mode == "rwc" else None
        )

    @property
    def uri(self) -> str:
        """The database as an absolute SQLite URI, e.g. 'file:///path/to/app.db?mode=ro'."""
        return self._uri

    @staticmethod
    def _to_uri(database: str | os.PathLike[str]) -> str:
        # urlsplit only takes str/bytes, so a Path must become a str first
        database = os.fspath(database)
        if not isinstance(database, str):
            raise TypeError(
                f"database must be a str or os.PathLike[str], got {database!r}"
            )
        parts = urlsplit(database)
        # a one-letter scheme is a Windows drive letter (C:\...), not a URI scheme
        is_uri = parts.scheme == "file"
        if not is_uri and len(parts.scheme) > 1:
            raise ValueError(
                f"database must be a path or a 'file:' URI, got {database!r}"
            )
        if is_uri:
            # SQLite only accepts an empty or 'localhost' authority
            if parts.netloc not in ("", "localhost"):
                raise ValueError(f"database URI must be on this host, got {database!r}")
            path = parts.path
            query = parts.query
        else:
            path, query = database, ""
        # checked before url2pathname(), which rejects ':memory:' on Windows ("Bad URL")
        if path in ("", ":memory:") or "memory" in parse_qs(query).get("mode", []):
            raise ValueError(
                f"in-memory and temporary databases aren't supported, got {database!r}"
            )
        if is_uri:
            path = url2pathname(path)
        # as_uri() percent-encodes characters with a meaning in URIs (e.g. '?', '#', '%') in the path
        uri = pathlib.Path(os.path.abspath(path)).as_uri()
        return f"{uri}?{query}" if query else uri

    @contextmanager
    def _transaction(self) -> Generator[sqlite3.Connection]:
        if self._directory is not None:
            os.makedirs(self._directory, exist_ok=True)
        # autocommit=True: sqlite3 doesn't open or commit transactions itself, BEGIN/COMMIT/ROLLBACK below are explicit
        conn = sqlite3.connect(self._uri, uri=True, autocommit=True)
        try:
            # neither takes effect inside a transaction, so both run before BEGIN
            # off by default in SQLite, per connection
            conn.execute("PRAGMA foreign_keys = ON")
            if not self._read_only:
                # persistent in the file: readers no longer wait for a writer, nor a writer for readers
                conn.execute("PRAGMA journal_mode = WAL")
            # IMMEDIATE takes the write lock now, waiting for it (up to the connection's 5s timeout) if another writer has it.
            # A DEFERRED transaction that reads, then writes after another connection committed, fails at once
            # with "database is locked" instead of waiting, e.g. reading a position, then updating it.
            # A read-only database can't take the write lock, and has nothing to write anyway.
            conn.execute("BEGIN DEFERRED" if self._read_only else "BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                # SQLite may have rolled back already, e.g. on a full disk
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            # also rolls back a transaction still open, e.g. if COMMIT failed
            conn.close()

    def _create_table_sql(self, table: SqlTable) -> list[str]:
        create_table, *create_indexes = super()._create_table_sql(table)
        # STRICT: values must be of the column's type, as in Postgres.
        # Otherwise SQLite stores any value in any column, e.g. text written by execute() into an INTEGER column.
        return [f"{create_table} STRICT", *create_indexes]

    def _to_dialect_type(self, sql_type: SqlType) -> str:
        # STRICT tables only allow INTEGER, REAL, TEXT, BLOB (and ANY).
        # SQLite has no boolean, UUID, date/time or JSON types:
        # booleans are stored as 0/1, the others as text (see _encode())
        return {
            SqlType.INTEGER: "INTEGER",
            SqlType.FLOAT: "REAL",
            SqlType.TEXT: "TEXT",
            SqlType.BOOLEAN: "INTEGER",
            SqlType.UUID: "TEXT",
            SqlType.TIMESTAMP: "TEXT",
            SqlType.DATE: "TEXT",
            SqlType.JSON: "TEXT",
            SqlType.BLOB: "BLOB",
        }[sql_type]

    def _encode(self, sql_type: SqlType, value: Any) -> Any:
        match sql_type:
            case SqlType.BOOLEAN:
                return int(value)
            # lowercase with hyphens, e.g. '1f2e3d4c-5b6a-4789-8abc-def012345678'
            case SqlType.UUID:
                return str(value)
            # always with microseconds and in UTC, e.g. '2025-01-01T00:00:00.000000+00:00',
            # so every timestamp has the same width and comparing the text compares the times
            case SqlType.TIMESTAMP:
                return value.isoformat(timespec="microseconds")
            case SqlType.DATE:
                return value.isoformat()
            case _:
                return value

    def _decode(self, sql_type: SqlType, value: Any) -> Any:
        match sql_type:
            case SqlType.BOOLEAN:
                return bool(value)
            case SqlType.TIMESTAMP:
                return datetime.datetime.fromisoformat(value)
            case SqlType.DATE:
                return datetime.date.fromisoformat(value)
            case _:
                return value
