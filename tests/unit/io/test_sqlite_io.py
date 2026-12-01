"""SQLiteIO tests: what is specific to SQLite, i.e. the database file, connections and transactions, and how values are stored.

What every SqlIO must do is tested in test_sql_io.py, which runs on SQLiteIO too.
"""

from __future__ import annotations

import datetime
import os
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing
from pathlib import Path

import pytest

from pfeed.io.sql_io import Column, Index, SqlTable, SqlType
from pfeed.io.sqlite_io import SQLiteIO

ITEMS = SqlTable(
    "items",
    (
        Column("id", SqlType.INTEGER),
        Column("name", SqlType.TEXT, nullable=True),
    ),
    primary_key=("id",),
    indexes=(Index("items_by_name", ("name",)),),
)
# one column of every SqlType
ALL_TYPES = SqlTable(
    "all_types",
    (
        Column("id", SqlType.INTEGER),
        Column("float_col", SqlType.FLOAT, nullable=True),
        Column("text_col", SqlType.TEXT, nullable=True),
        Column("bool_col", SqlType.BOOLEAN, nullable=True),
        Column("uuid_col", SqlType.UUID, nullable=True),
        Column("ts_col", SqlType.TIMESTAMP, nullable=True),
        Column("date_col", SqlType.DATE, nullable=True),
        Column("json_col", SqlType.JSON, nullable=True),
        Column("blob_col", SqlType.BLOB, nullable=True),
    ),
    primary_key=("id",),
)
ID = uuid.UUID("1F2E3D4C-5B6A-4789-8ABC-DEF012345678")
HKT = datetime.timezone(datetime.timedelta(hours=8))


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "test.db"


@pytest.fixture
def io(path: Path) -> SQLiteIO:
    io = SQLiteIO(path)
    io.create_tables([ITEMS, ALL_TYPES])
    return io


class TestDatabase:
    def test_path(self, path: Path):
        assert SQLiteIO(path).uri == path.as_uri()
        assert SQLiteIO(str(path)).uri == path.as_uri()

    def test_relative_path_is_made_absolute(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.chdir(tmp_path)
        assert SQLiteIO("test.db").uri == (tmp_path / "test.db").as_uri()
        assert SQLiteIO("file:test.db").uri == (tmp_path / "test.db").as_uri()

    @pytest.mark.parametrize("authority", ["", "//", "//localhost"])
    def test_uri_keeps_its_options(self, path: Path, authority: str):
        # the URI's path, e.g. '/tmp/test.db', or '/C:/Temp/test.db' on Windows
        uri_path = path.as_uri().removeprefix("file://")
        assert SQLiteIO(f"file:{authority}{uri_path}?mode=ro").uri == (
            f"{path.as_uri()}?mode=ro"
        )

    def test_special_characters_in_the_path(self, tmp_path: Path):
        """'?', '#' and '%' would otherwise be read as the URI's query, fragment and escapes."""
        # Windows doesn't allow '?' in file names
        name = "a#c%20d.db" if sys.platform == "win32" else "a?b#c%20d.db"
        SQLiteIO(tmp_path / name).create_tables([ITEMS])
        assert os.listdir(tmp_path) == [name]

    def test_windows_drive_letter_is_a_path(self):
        """'C:' parses as a one-letter URI scheme."""
        # an absolute path on Windows, a relative one elsewhere
        assert (
            SQLiteIO("C:/db/test.db").uri
            == Path(os.path.abspath("C:/db/test.db")).as_uri()
        )

    @pytest.mark.parametrize(
        "database",
        [
            "",
            ":memory:",
            "file::memory:",
            "file:test.db?mode=memory",
            "file:?cache=shared",
        ],
    )
    def test_in_memory_and_temporary_databases_are_rejected(self, database: str):
        """Each transaction opens a new connection, which would see a new, empty database."""
        with pytest.raises(ValueError, match="in-memory"):
            SQLiteIO(database)

    @pytest.mark.parametrize("database", ["http://host/test.db", "file://host/test.db"])
    def test_other_uris_are_rejected(self, database: str):
        with pytest.raises(ValueError, match=r"'file:' URI|this host"):
            SQLiteIO(database)

    def test_bytes_path_is_rejected(self):
        with pytest.raises(TypeError):
            SQLiteIO(b"test.db")  # ty: ignore[invalid-argument-type]


class TestFile:
    def test_nothing_is_created_until_used(self, tmp_path: Path):
        SQLiteIO(tmp_path / "dir" / "test.db")
        assert not (tmp_path / "dir").exists()

    def test_creates_the_file_and_its_directories(self, tmp_path: Path):
        path = tmp_path / "a" / "b" / "test.db"
        SQLiteIO(path).create_tables([ITEMS])
        assert path.is_file()

    @pytest.mark.parametrize("mode", ["rw", "ro"])
    def test_only_the_default_mode_creates_the_file(self, tmp_path: Path, mode: str):
        path = tmp_path / "dir" / "test.db"
        io = SQLiteIO(f"file:{path}?mode={mode}")
        with pytest.raises(sqlite3.OperationalError, match="unable to open"):
            io.execute("SELECT 1")
        assert not (tmp_path / "dir").exists()

    def test_write_ahead_log_is_persistent(self, io: SQLiteIO, path: Path):
        """WAL: readers don't wait for a writer, nor a writer for readers."""
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)


class TestReadOnly:
    @pytest.fixture
    def read_only(self, io: SQLiteIO, path: Path) -> SQLiteIO:
        io.insert(ITEMS, [{"id": 1, "name": "a"}])
        return SQLiteIO(f"file:{path}?mode=ro")

    def test_reads(self, read_only: SQLiteIO):
        assert read_only.read(ITEMS).rows() == [(1, "a")]

    def test_cannot_write(self, read_only: SQLiteIO):
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            read_only.insert(ITEMS, [{"id": 2, "name": "b"}])

    def test_does_not_block_writers(self, read_only: SQLiteIO, io: SQLiteIO):
        """A read-only transaction doesn't take the write lock, it reads a snapshot."""
        with read_only.transaction() as conn:
            assert read_only.read(ITEMS, conn=conn).height == 1
            io.insert(ITEMS, [{"id": 2, "name": "b"}])
            assert read_only.read(ITEMS, conn=conn).height == 1
        assert read_only.read(ITEMS).height == 2


class TestTransaction:
    def test_foreign_keys_are_enforced(self, io: SQLiteIO):
        """Off by default in SQLite, on for every connection."""
        assert io.execute("PRAGMA foreign_keys") == [(1,)]

    def test_takes_the_write_lock_when_it_begins(self, io: SQLiteIO, path: Path):
        with (
            io.transaction(),
            closing(sqlite3.connect(path, timeout=0)) as other,
            pytest.raises(sqlite3.OperationalError, match="locked"),
        ):
            other.execute("BEGIN IMMEDIATE")

    def test_waits_for_another_writer(self, io: SQLiteIO):
        """It doesn't fail with "database is locked", e.g. after reading in a transaction."""
        writing = threading.Event()

        def write() -> None:
            with io.transaction() as conn:
                io.insert(ITEMS, [{"id": 1, "name": "a"}], conn=conn)
                writing.set()
                time.sleep(0.2)

        thread = threading.Thread(target=write)
        thread.start()
        assert writing.wait(timeout=5)
        with io.transaction() as conn:
            assert io.read(ITEMS, conn=conn).height == 1  # after the other committed
            io.insert(ITEMS, [{"id": 2, "name": "b"}], conn=conn)
        thread.join()
        assert io.read(ITEMS).height == 2

    def test_connection_is_closed_after(self, io: SQLiteIO):
        """Each transaction opens its own connection."""
        with io.transaction() as conn:
            pass
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            conn.execute("SELECT 1")
        with pytest.raises(RuntimeError), io.transaction() as conn:
            raise RuntimeError
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            conn.execute("SELECT 1")

    def test_error_after_sqlite_rolled_back(self, io: SQLiteIO):
        """The error is raised, not "cannot rollback - no transaction is active"."""
        with pytest.raises(RuntimeError), io.transaction() as conn:
            io.insert(ITEMS, [{"id": 1, "name": "a"}], conn=conn)
            conn.execute("ROLLBACK")
            raise RuntimeError
        assert io.read(ITEMS).is_empty()

    def test_failed_commit_keeps_nothing(self, io: SQLiteIO):
        """A deferred foreign key is only checked at COMMIT."""
        parents = SqlTable("parents", (Column("id", SqlType.INTEGER),), ("id",))
        children = SqlTable(
            "children",
            (Column("id", SqlType.INTEGER), Column("parent_id", SqlType.INTEGER)),
            primary_key=("id",),
            constraints=(
                'FOREIGN KEY ("parent_id") REFERENCES "parents" ("id") DEFERRABLE INITIALLY DEFERRED',
            ),
        )
        io.create_tables([parents, children])
        with (
            pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"),
            io.transaction() as conn,
        ):
            io.insert(children, [{"id": 1, "parent_id": 1}], conn=conn)
        assert io.read(children).is_empty()
        # the write lock was released
        io.insert(ITEMS, [{"id": 1, "name": "a"}])


class TestTables:
    def test_creates_tables_and_indexes(self, io: SQLiteIO):
        assert io.execute(
            "SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
        ) == [
            ("table", "all_types"),
            ("table", "items"),
            ("index", "items_by_name"),
        ]

    def test_column_types(self, io: SQLiteIO):
        # PRAGMA table_info rows: (cid, name, type, notnull, default, pk)
        assert [
            (name, type_, notnull)
            for _, name, type_, notnull, _, _ in io.execute(
                "PRAGMA table_info('all_types')"
            )
        ] == [
            ("id", "INTEGER", 1),
            ("float_col", "REAL", 0),
            ("text_col", "TEXT", 0),
            ("bool_col", "INTEGER", 0),
            ("uuid_col", "TEXT", 0),
            ("ts_col", "TEXT", 0),
            ("date_col", "TEXT", 0),
            ("json_col", "TEXT", 0),
            ("blob_col", "BLOB", 0),
        ]

    def test_tables_are_strict(self, io: SQLiteIO):
        """Otherwise SQLite stores any value in any column, e.g. text in an INTEGER column."""
        assert io.execute(
            "SELECT name, strict FROM pragma_table_list WHERE schema = 'main' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ) == [("all_types", 1), ("items", 1)]
        with pytest.raises(sqlite3.IntegrityError, match="datatype mismatch"):
            io.execute('INSERT INTO "items" ("id") VALUES (?)', ["abc"])


class TestStoredValues:
    def test_every_type(self, io: SQLiteIO):
        io.insert(
            ALL_TYPES,
            [
                {
                    "id": 1,
                    "float_col": 3,
                    "text_col": "a",
                    "bool_col": True,
                    "uuid_col": ID,
                    "ts_col": datetime.datetime(2025, 1, 1, 8, tzinfo=HKT),
                    "date_col": datetime.date(2025, 1, 1),
                    "json_col": {"x": [1, None]},
                    "blob_col": b"\x00\xff",
                }
            ],
        )
        columns = ALL_TYPES.column_names[1:]
        [row] = io.execute(
            "SELECT "
            + ", ".join(f'typeof("{name}"), "{name}"' for name in columns)
            + ' FROM "all_types"'
        )
        assert dict(
            zip(columns, zip(row[::2], row[1::2], strict=True), strict=True)
        ) == {
            "float_col": ("real", 3.0),
            "text_col": ("text", "a"),
            "bool_col": ("integer", 1),
            # lowercase with hyphens
            "uuid_col": ("text", "1f2e3d4c-5b6a-4789-8abc-def012345678"),
            # in UTC, always with microseconds
            "ts_col": ("text", "2025-01-01T00:00:00.000000+00:00"),
            "date_col": ("text", "2025-01-01"),
            "json_col": ("text", '{"x": [1, null]}'),
            "blob_col": ("blob", b"\x00\xff"),
        }

    def test_timestamps_sort_as_text(self, io: SQLiteIO):
        """Every timestamp has the same width and time zone, so comparing the text compares the times."""
        times = [
            datetime.datetime(
                2025, 1, 1, 8, 0, 0, 1, tzinfo=HKT
            ),  # 00:00:00.000001 UTC
            datetime.datetime(2025, 1, 1, 0, tzinfo=datetime.UTC),
            datetime.datetime(2024, 12, 31, 23, 59, 59, 999999, tzinfo=datetime.UTC),
            datetime.datetime(
                2024, 12, 31, 20, tzinfo=datetime.timezone(-datetime.timedelta(hours=5))
            ),
        ]
        io.insert(ALL_TYPES, [{"id": i, "ts_col": t} for i, t in enumerate(times)])
        assert io.execute('SELECT "id" FROM "all_types" ORDER BY "ts_col"') == [
            (2,),
            (1,),
            (0,),
            (3,),
        ]

    def test_placeholder(self, io: SQLiteIO):
        assert io.execute(f"SELECT {io.placeholder}", [1]) == [(1,)]
