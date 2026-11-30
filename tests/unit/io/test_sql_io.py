"""SqlIO tests: tables declared by the user, rows checked/converted by SqlType, atomic methods and transactions.

SqlIO is abstract, so these tests run on every dialect (see DIALECTS) and only assert what every dialect must do:
errors are the DB-API driver's, raw SQL uses io.placeholder, and nothing reads the dialect's catalog or storage.
What is specific to a dialect is tested in its own file, e.g. test_sqlite_io.py.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path
    from types import ModuleType

    from pytest_mock import MockerFixture

import datetime
import math
import sqlite3
import uuid
from dataclasses import dataclass

import polars as pl
import pytest

from pfeed.io.sql_io import Column, Index, SqlIO, SQLTable, SqlType
from pfeed.io.sqlite_io import SQLiteIO

FUNDS = SQLTable(
    "funds",
    (
        Column("fund_id", SqlType.UUID),
        Column("fund_name", SqlType.TEXT),
        Column("aum", SqlType.FLOAT, nullable=True),
    ),
    primary_key=("fund_id",),
    constraints=('UNIQUE ("fund_name")',),
)
CHATS = SQLTable(
    "chats",
    (
        Column("chat_id", SqlType.UUID),
        Column("fund_id", SqlType.UUID),
        Column("is_main", SqlType.BOOLEAN),
    ),
    primary_key=("chat_id",),
    constraints=(
        'FOREIGN KEY ("fund_id") REFERENCES "funds" ("fund_id") ON DELETE CASCADE',
    ),
    indexes=(
        Index(
            "chats_one_main_per_fund",
            ("fund_id",),
            unique=True,
            where='"is_main" = TRUE',
        ),
    ),
)
# one column of every SqlType
ALL_TYPES = SQLTable(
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
NO_KEY = SQLTable("events", (Column("name", SqlType.TEXT),))
FUND_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
OTHER_FUND_ID = uuid.UUID("00000000-0000-4000-8000-000000000002")
HKT = datetime.timezone(datetime.timedelta(hours=8))


@dataclass(frozen=True)
class Dialect:
    # returns an IO on a new, empty database
    make_io: Callable[[Path], SqlIO]
    # the IO's DB-API (PEP 249) driver module, for its exceptions, e.g. driver.IntegrityError
    driver: ModuleType


DIALECTS = [
    pytest.param(
        Dialect(lambda tmp_path: SQLiteIO(tmp_path / "test.db"), sqlite3), id="sqlite"
    ),
]


@pytest.fixture(params=DIALECTS)
def dialect(request: pytest.FixtureRequest) -> Dialect:
    return request.param


@pytest.fixture
def driver(dialect: Dialect) -> ModuleType:
    return dialect.driver


@pytest.fixture
def new_io(dialect: Dialect, tmp_path: Path) -> SqlIO:
    """An IO on an empty database."""
    return dialect.make_io(tmp_path)


@pytest.fixture
def io(new_io: SqlIO) -> SqlIO:
    new_io.create_tables([FUNDS, CHATS, ALL_TYPES, NO_KEY])
    return new_io


def table_exists(io: SqlIO, driver: ModuleType, name: str) -> bool:
    try:
        io.execute(f'SELECT 1 FROM "{name}" WHERE 1 = 0')
    except driver.Error:
        return False
    return True


def fund(fund_id: uuid.UUID = FUND_ID, name: str = "alpha", aum: float | None = 1.5):
    return {"fund_id": fund_id, "fund_name": name, "aum": aum}


class TestDeclarations:
    @pytest.mark.parametrize(
        "name",
        ["", "Funds", "1funds", "fund-name", "fund name", 'f"', "a" * 64, "café"],
    )
    def test_identifiers_must_be_lowercase_snake_case(self, name: str):
        """Names mean the same in every dialect: no case folding (SQLite) or truncation past 63 bytes (Postgres)."""
        with pytest.raises(ValueError, match="snake_case"):
            Column(name, SqlType.TEXT)
        with pytest.raises(ValueError, match="snake_case"):
            Index(name, ("a",))
        with pytest.raises(ValueError, match="snake_case"):
            SQLTable(name, (Column("a", SqlType.TEXT),))

    def test_longest_identifier(self):
        SQLTable("a" * 63, (Column("b" * 63, SqlType.TEXT),))

    def test_column_type_must_be_sql_type(self):
        with pytest.raises(TypeError):
            Column("a", "TEXT")  # ty: ignore[invalid-argument-type]

    def test_index_needs_columns(self):
        with pytest.raises(ValueError, match="no columns"):
            Index("idx", ())

    def test_table_needs_columns(self):
        with pytest.raises(ValueError, match="no columns"):
            SQLTable("t", ())

    def test_duplicate_columns(self):
        with pytest.raises(ValueError, match="duplicate"):
            SQLTable("t", (Column("a", SqlType.TEXT), Column("a", SqlType.INTEGER)))

    @pytest.mark.parametrize(
        "kwargs",
        [{"primary_key": ("b",)}, {"indexes": (Index("idx", ("b",)),)}],
    )
    def test_key_and_index_columns_must_exist(self, kwargs: dict[str, Any]):
        with pytest.raises(ValueError, match="no columns"):
            SQLTable("t", (Column("a", SqlType.TEXT),), **kwargs)

    def test_primary_key_cannot_be_nullable(self):
        """SQLite would allow NULL (even several) in a TEXT primary key, Postgres wouldn't."""
        with pytest.raises(ValueError, match="nullable"):
            SQLTable(
                "t", (Column("a", SqlType.TEXT, nullable=True),), primary_key=("a",)
            )

    def test_column_lookup(self):
        assert FUNDS.column("aum") == Column("aum", SqlType.FLOAT, nullable=True)
        assert FUNDS.column_names == ["fund_id", "fund_name", "aum"]
        with pytest.raises(KeyError):
            FUNDS.column("missing")


class TestCreateTables:
    def test_creates_tables(self, io: SqlIO, driver: ModuleType):
        """Their indexes are tested by test_constraints_and_indexes_are_enforced."""
        for name in ("funds", "chats", "all_types", "events"):
            assert table_exists(io, driver, name)

    def test_is_idempotent_and_keeps_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        io.create_tables([FUNDS, CHATS])
        assert io.read(FUNDS).height == 1

    @pytest.mark.parametrize(
        "tables",
        [
            [FUNDS, FUNDS],
            [
                SQLTable(
                    "a", (Column("x", SqlType.TEXT),), indexes=(Index("idx", ("x",)),)
                ),
                SQLTable(
                    "b", (Column("x", SqlType.TEXT),), indexes=(Index("idx", ("x",)),)
                ),
            ],
        ],
    )
    def test_duplicate_names_raise(
        self, new_io: SqlIO, driver: ModuleType, tables: list[SQLTable]
    ):
        """An index name is per database, a second one would silently not be created."""
        with pytest.raises(ValueError, match="duplicate"):
            new_io.create_tables(tables)
        for name in {table.name for table in tables}:
            assert not table_exists(new_io, driver, name)

    def test_failure_creates_nothing(self, new_io: SqlIO, driver: ModuleType):
        bad = SQLTable(
            "bad", (Column("x", SqlType.TEXT),), constraints=("NOT VALID SQL",)
        )
        with pytest.raises(driver.Error):
            new_io.create_tables([FUNDS, bad])
        assert not table_exists(new_io, driver, "funds")

    def test_constraints_and_indexes_are_enforced(self, io: SqlIO, driver: ModuleType):
        io.insert(FUNDS, [fund()])
        with pytest.raises(driver.IntegrityError, match=r"(?i)unique"):
            io.insert(FUNDS, [fund(OTHER_FUND_ID)])
        io.insert(
            CHATS, [{"chat_id": uuid.uuid4(), "fund_id": FUND_ID, "is_main": True}]
        )
        # the partial unique index: one main chat per fund, any number of others
        with pytest.raises(driver.IntegrityError, match=r"(?i)unique"):
            io.insert(
                CHATS, [{"chat_id": uuid.uuid4(), "fund_id": FUND_ID, "is_main": True}]
            )
        io.insert(
            CHATS, [{"chat_id": uuid.uuid4(), "fund_id": FUND_ID, "is_main": False}]
        )
        with pytest.raises(driver.IntegrityError, match=r"(?i)foreign key"):
            io.insert(
                CHATS,
                [{"chat_id": uuid.uuid4(), "fund_id": OTHER_FUND_ID, "is_main": False}],
            )
        # ON DELETE CASCADE: deleting the fund deletes its chats, only the fund is counted
        assert io.delete(FUNDS, {"fund_id": FUND_ID}) == 1
        assert io.read(CHATS).is_empty()

    def test_column_types_are_enforced(self, io: SqlIO, driver: ModuleType):
        """Even for values written by raw SQL, which SqlIO doesn't check."""
        with pytest.raises(driver.Error):
            io.execute(
                f'INSERT INTO "all_types" ("id") VALUES ({io.placeholder})', ["abc"]
            )


class TestValues:
    def test_round_trip_every_type(self, io: SqlIO):
        row = {
            "id": 2**63 - 1,
            "float_col": -math.inf,
            "text_col": "héllo '\" %s ?",
            "bool_col": False,
            "uuid_col": FUND_ID,
            "ts_col": datetime.datetime(2025, 1, 1, 8, 0, 0, 123456, tzinfo=HKT),
            "date_col": datetime.date(2025, 1, 1),
            "json_col": {"tags": ["a", 1, None], "nested": {"x": 1.5}},
            "blob_col": b"\x00\xff",
        }
        io.insert(ALL_TYPES, [row])
        df = io.read(ALL_TYPES)
        assert df.schema == pl.Schema(
            {
                "id": pl.Int64(),
                "float_col": pl.Float64(),
                "text_col": pl.String(),
                "bool_col": pl.Boolean(),
                "uuid_col": pl.String(),
                "ts_col": pl.Datetime("us", "UTC"),
                "date_col": pl.Date(),
                "json_col": pl.String(),
                "blob_col": pl.Binary(),
            }
        )
        assert df.row(0, named=True) == {
            **row,
            "uuid_col": str(FUND_ID),
            # the same instant, in UTC
            "ts_col": datetime.datetime(
                2025, 1, 1, 0, 0, 0, 123456, tzinfo=datetime.UTC
            ),
            "json_col": '{"tags": ["a", 1, null], "nested": {"x": 1.5}}',
        }

    def test_nulls_round_trip(self, io: SqlIO):
        io.insert(ALL_TYPES, [{"id": 1}])
        assert io.read(ALL_TYPES).row(0, named=True) == {
            "id": 1,
            **{name: None for name in ALL_TYPES.column_names[1:]},
        }

    def test_empty_read_keeps_dtypes(self, io: SqlIO):
        df = io.read(ALL_TYPES)
        assert df.is_empty()
        assert df.schema["ts_col"] == pl.Datetime("us", "UTC")
        assert df.schema["uuid_col"] == pl.String()

    @pytest.mark.parametrize(
        ("column", "value", "stored"),
        [
            ("float_col", 3, 3.0),
            ("uuid_col", str(FUND_ID), str(FUND_ID)),
            # any form uuid.UUID parses is normalized
            ("uuid_col", FUND_ID.hex.upper(), str(FUND_ID)),
            ("blob_col", bytearray(b"ab"), b"ab"),
            ("blob_col", memoryview(b"ab"), b"ab"),
            ("json_col", "text", '"text"'),
            ("json_col", [1, 2], "[1, 2]"),
        ],
    )
    def test_accepted_values_are_normalized(
        self, io: SqlIO, column: str, value: Any, stored: Any
    ):
        io.insert(ALL_TYPES, [{"id": 1, column: value}])
        assert io.read(ALL_TYPES, columns=[column]).item() == stored

    @pytest.mark.parametrize(
        ("column", "value"),
        [
            ("id", True),  # a bool is an int, but not an INTEGER
            ("id", 1.0),
            ("id", "1"),
            ("float_col", math.nan),  # SQLite would store NaN as NULL
            ("float_col", False),
            ("float_col", "1.5"),
            ("text_col", 1),  # SQLite would store '1', Postgres would raise
            ("text_col", "a\x00b"),  # Postgres can't store NUL characters
            ("bool_col", 1),
            ("uuid_col", "not-a-uuid"),
            ("uuid_col", 1),
            ("ts_col", datetime.datetime(2025, 1, 1)),  # naive
            ("ts_col", datetime.date(2025, 1, 1)),
            ("ts_col", "2025-01-01T00:00:00+00:00"),
            ("date_col", datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)),
            ("date_col", "2025-01-01"),
            ("json_col", {"x": math.nan}),
            ("json_col", {"x": object()}),
            ("blob_col", "ab"),
        ],
    )
    def test_rejected_values(self, io: SqlIO, column: str, value: Any):
        with pytest.raises(ValueError, match=column):
            io.insert(ALL_TYPES, [{"id": 1, column: value}])
        assert io.read(ALL_TYPES).is_empty()

    def test_values_from_a_dataframe(self, io: SqlIO):
        """A DataFrame has no UUID dtype (str) and its datetimes are aware only if its dtype has a time zone."""
        df = pl.DataFrame(
            {
                "id": [1, 2],
                "uuid_col": [str(FUND_ID), None],
                "ts_col": [datetime.datetime(2025, 1, 1), None],
                "json_col": [[1], None],
            }
        ).with_columns(pl.col("ts_col").dt.replace_time_zone("Asia/Hong_Kong"))
        io.insert(ALL_TYPES, df)
        result = io.read(ALL_TYPES, columns=["id", "uuid_col", "ts_col", "json_col"])
        assert result.rows() == [
            (
                1,
                str(FUND_ID),
                datetime.datetime(2024, 12, 31, 16, tzinfo=datetime.UTC),
                "[1]",
            ),
            (2, None, None, None),
        ]
        with pytest.raises(ValueError, match="ts_col"):
            io.insert(
                ALL_TYPES,
                pl.DataFrame({"id": [3], "ts_col": [datetime.datetime(2025, 1, 1)]}),
            )


class TestInsert:
    def test_insert(self, io: SqlIO):
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta", None)])
        assert sorted(io.read(FUNDS).rows()) == [
            (str(FUND_ID), "alpha", 1.5),
            (str(OTHER_FUND_ID), "beta", None),
        ]

    def test_missing_nullable_column_gets_null(self, io: SqlIO):
        io.insert(FUNDS, [{"fund_id": FUND_ID, "fund_name": "alpha"}])
        assert io.read(FUNDS, columns=["aum"]).item() is None

    def test_missing_not_null_column_raises(self, io: SqlIO, driver: ModuleType):
        with pytest.raises(driver.IntegrityError, match=r"(?i)not.null"):
            io.insert(FUNDS, [{"fund_id": FUND_ID}])

    def test_no_rows_is_a_no_op(self, io: SqlIO):
        io.insert(FUNDS, [])
        io.insert(FUNDS, pl.DataFrame())
        assert io.read(FUNDS).is_empty()

    @pytest.mark.parametrize(
        ("rows", "match"),
        [
            ([{**fund(), "extra": 1}], "no columns"),
            ([fund(), {"fund_id": OTHER_FUND_ID, "fund_name": "beta"}], "same columns"),
            ([{"fund_name": "alpha", "aum": 1.0}], "primary key"),
            ([fund(None)], "primary key"),  # ty: ignore[invalid-argument-type]
        ],
    )
    def test_invalid_rows_raise(
        self, io: SqlIO, rows: list[dict[str, Any]], match: str
    ):
        with pytest.raises(ValueError, match=match):
            io.insert(FUNDS, rows)
        assert io.read(FUNDS).is_empty()

    def test_missing_integer_key_is_not_generated(self, io: SqlIO):
        """SQLite would generate a missing INTEGER primary key, Postgres would raise."""
        with pytest.raises(ValueError, match="primary key"):
            io.insert(ALL_TYPES, [{"text_col": "a"}])

    def test_violation_inserts_none(self, io: SqlIO, driver: ModuleType):
        """The duplicate is the last row, the rows before it aren't kept."""
        with pytest.raises(driver.IntegrityError):
            io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta"), fund(name="gamma")])
        assert io.read(FUNDS).is_empty()

    def test_table_without_primary_key(self, io: SqlIO):
        io.insert(NO_KEY, [{"name": "a"}, {"name": "a"}])
        assert io.read(NO_KEY).height == 2


class TestUpsert:
    def test_inserts_or_updates_by_primary_key(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        io.upsert(FUNDS, [fund(aum=None), fund(OTHER_FUND_ID, "beta")])
        assert sorted(io.read(FUNDS).rows()) == [
            (str(FUND_ID), "alpha", None),
            (str(OTHER_FUND_ID), "beta", 1.5),
        ]

    def test_same_key_twice_keeps_the_last(self, io: SqlIO):
        io.upsert(FUNDS, [fund(aum=1.0), fund(aum=2.0)])
        assert io.read(FUNDS, columns=["aum"]).item() == 2.0

    def test_requires_every_column(self, io: SqlIO):
        with pytest.raises(ValueError, match="every column"):
            io.upsert(FUNDS, [{"fund_id": FUND_ID, "fund_name": "alpha"}])

    def test_requires_primary_key(self, io: SqlIO):
        with pytest.raises(ValueError, match="primary key"):
            io.upsert(NO_KEY, [{"name": "a"}])

    def test_key_only_table(self, new_io: SqlIO):
        tags = SQLTable("tags", (Column("tag", SqlType.TEXT),), primary_key=("tag",))
        new_io.create_tables([tags])
        new_io.upsert(tags, [{"tag": "a"}])
        new_io.upsert(tags, [{"tag": "a"}, {"tag": "b"}])
        assert sorted(new_io.read(tags)["tag"]) == ["a", "b"]

    def test_violating_another_constraint_writes_none(
        self, io: SqlIO, driver: ModuleType
    ):
        io.insert(FUNDS, [fund()])
        with pytest.raises(driver.IntegrityError, match=r"(?i)unique"):
            io.upsert(FUNDS, [fund(OTHER_FUND_ID, "beta"), fund(uuid.uuid4(), "alpha")])
        assert io.read(FUNDS)["fund_name"].to_list() == ["alpha"]

    def test_no_rows_is_a_no_op(self, io: SqlIO):
        io.upsert(FUNDS, [])
        assert io.read(FUNDS).is_empty()


class TestUpdate:
    def test_sets_given_columns_of_matching_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta")])
        assert io.update(FUNDS, {"aum": 9.0}, {"fund_id": str(FUND_ID)}) == 1
        assert sorted(io.read(FUNDS).rows()) == [
            (str(FUND_ID), "alpha", 9.0),
            (str(OTHER_FUND_ID), "beta", 1.5),
        ]

    def test_returns_matched_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta")])
        assert (
            io.update(FUNDS, {"aum": 1.5}, {"aum": 1.5}) == 2
        )  # matched, even if unchanged
        assert io.update(FUNDS, {"aum": 0.0}, {"fund_id": uuid.uuid4()}) == 0

    @pytest.mark.parametrize(
        ("values", "where"), [({}, {"fund_id": FUND_ID}), ({"aum": 1.0}, {})]
    )
    def test_requires_values_and_where(
        self, io: SqlIO, values: dict[str, Any], where: dict[str, Any]
    ):
        with pytest.raises(ValueError):
            io.update(FUNDS, values, where)

    def test_checks_values(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        with pytest.raises(ValueError, match="aum"):
            io.update(FUNDS, {"aum": math.nan}, {"fund_id": FUND_ID})
        with pytest.raises(KeyError):
            io.update(FUNDS, {"missing": 1}, {"fund_id": FUND_ID})


class TestDelete:
    def test_deletes_matching_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta")])
        assert io.delete(FUNDS, {"fund_id": FUND_ID}) == 1
        assert io.read(FUNDS)["fund_name"].to_list() == ["beta"]

    def test_requires_where(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        with pytest.raises(ValueError, match="where"):
            io.delete(FUNDS, {})
        assert io.read(FUNDS).height == 1


class TestWhere:
    @pytest.fixture
    def io_with_funds(self, io: SqlIO) -> SqlIO:
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta", None)])
        return io

    @pytest.mark.parametrize(
        ("where", "names"),
        [
            ({"fund_name": "alpha"}, ["alpha"]),
            ({"fund_id": FUND_ID, "fund_name": "beta"}, []),  # ANDed
            ({"aum": None}, ["beta"]),  # IS NULL
            ({"fund_name": ["alpha", "beta"]}, ["alpha", "beta"]),  # IN
            ({"fund_name": ("beta",)}, ["beta"]),
            ({"fund_name": {"alpha"}}, ["alpha"]),
            ({"fund_id": [str(FUND_ID), OTHER_FUND_ID]}, ["alpha", "beta"]),
            ({"fund_name": []}, []),  # matches nothing
            ({}, ["alpha", "beta"]),  # read() only: no filter
            (None, ["alpha", "beta"]),
        ],
    )
    def test_filters(
        self,
        io_with_funds: SqlIO,
        where: dict[str, Any] | None,
        names: list[str],
    ):
        assert sorted(io_with_funds.read(FUNDS, where)["fund_name"]) == names

    def test_values_are_checked(self, io_with_funds: SqlIO):
        with pytest.raises(ValueError, match="fund_id"):
            io_with_funds.read(FUNDS, {"fund_id": "not-a-uuid"})
        with pytest.raises(KeyError):
            io_with_funds.read(FUNDS, {"missing": 1})

    def test_in_cannot_contain_none(self, io_with_funds: SqlIO):
        """IN never matches NULL, the None would silently match nothing."""
        with pytest.raises(ValueError, match="None"):
            io_with_funds.read(FUNDS, {"aum": [1.5, None]})

    def test_json_columns_cannot_be_filtered(self, io: SqlIO):
        with pytest.raises(ValueError, match="JSON"):
            io.read(ALL_TYPES, {"json_col": {"x": 1}})


class TestRead:
    def test_columns(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        df = io.read(FUNDS, columns=["aum", "fund_name"])
        assert df.columns == ["aum", "fund_name"]
        assert df.rows() == [(1.5, "alpha")]

    @pytest.mark.parametrize(
        ("columns", "error"),
        [([], ValueError), (["aum", "aum"], ValueError), (["missing"], KeyError)],
    )
    def test_invalid_columns(
        self, io: SqlIO, columns: list[str], error: type[Exception]
    ):
        with pytest.raises(error):
            io.read(FUNDS, columns=columns)


class TestTransaction:
    def test_commits_together(self, io: SqlIO):
        with io.transaction() as conn:
            io.insert(FUNDS, [fund()], conn=conn)
            io.insert(
                CHATS,
                [{"chat_id": uuid.uuid4(), "fund_id": FUND_ID, "is_main": True}],
                conn=conn,
            )
            # visible inside the transaction
            assert io.read(FUNDS, conn=conn).height == 1
        assert io.read(FUNDS).height == 1
        assert io.read(CHATS).height == 1

    def test_rolls_back_together(self, io: SqlIO, driver: ModuleType):
        with pytest.raises(RuntimeError), io.transaction() as conn:
            io.insert(FUNDS, [fund()], conn=conn)
            io.create_tables(
                [SQLTable("new_table", (Column("a", SqlType.TEXT),))], conn=conn
            )
            raise RuntimeError
        assert io.read(FUNDS).is_empty()
        # DDL is part of the transaction too
        assert not table_exists(io, driver, "new_table")

    def test_failed_method_keeps_none_of_its_changes(
        self, io: SqlIO, driver: ModuleType
    ):
        """In a transaction, a failed method is rolled back to its savepoint, the transaction goes on and commits."""
        with io.transaction() as conn:
            io.insert(FUNDS, [fund()], conn=conn)
            with pytest.raises(driver.IntegrityError):
                # beta is inserted before the duplicate alpha fails
                io.insert(
                    FUNDS,
                    [fund(OTHER_FUND_ID, "beta"), fund(uuid.uuid4(), "alpha")],
                    conn=conn,
                )
            io.insert(FUNDS, [fund(OTHER_FUND_ID, "gamma")], conn=conn)
        assert sorted(io.read(FUNDS)["fund_name"]) == ["alpha", "gamma"]

    def test_nested_transaction(self, io: SqlIO):
        with io.transaction() as conn:
            io.insert(FUNDS, [fund()], conn=conn)
            with pytest.raises(RuntimeError), io.transaction(conn) as inner:
                io.insert(FUNDS, [fund(OTHER_FUND_ID, "beta")], conn=inner)
                raise RuntimeError
            with io.transaction(conn) as inner:
                io.update(FUNDS, {"aum": 2.0}, {"fund_id": FUND_ID}, conn=inner)
        assert io.read(FUNDS).rows() == [(str(FUND_ID), "alpha", 2.0)]


class TestExecute:
    def test_params_are_passed_only_if_given(self, mocker: MockerFixture):
        """Given params (even empty ones), e.g. psycopg would treat a literal "%" in the SQL as a placeholder."""
        cursor = mocker.Mock()
        SqlIO._run(cursor, "SELECT '%'", [])
        cursor.execute.assert_called_once_with("SELECT '%'")
        cursor.reset_mock()
        SqlIO._run(cursor, "SELECT %s", [1])
        cursor.execute.assert_called_once_with("SELECT %s", (1,))

    def test_select_returns_driver_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund(), fund(OTHER_FUND_ID, "beta")])
        rows = io.execute(
            f'SELECT "fund_name" FROM "funds" WHERE "aum" > {io.placeholder} ORDER BY "fund_name" DESC LIMIT 1',
            [1.0],
        )
        assert rows == [("beta",)]

    def test_statement_without_rows(self, io: SqlIO):
        io.insert(FUNDS, [fund()])
        assert io.execute('DELETE FROM "funds" WHERE "fund_name" LIKE \'al%\'') == []
        assert io.read(FUNDS).is_empty()


def test_str(io: SqlIO):
    assert str(io) == type(io).__name__


def test_sql_io_is_abstract():
    with pytest.raises(TypeError):
        SqlIO()  # ty: ignore[abstract-class-instantiation]
