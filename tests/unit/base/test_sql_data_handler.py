"""SQLDataHandler tests: its tables created in its transactions, once per handler, through SQLiteIO."""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from pathlib import Path

    from pytest_mock import MockerFixture

import pytest

from pfeed.base.sql_data_handler import SQLDataHandler
from pfeed.io.sql_io import Column, SQLTable, SqlType
from pfeed.io.sqlite_io import SQLiteIO

PARENTS = SQLTable("parents", (Column("id", SqlType.INTEGER),), primary_key=("id",))
CHILDREN = SQLTable(
    "children",
    (Column("id", SqlType.INTEGER), Column("parent_id", SqlType.INTEGER)),
    primary_key=("id",),
    constraints=('FOREIGN KEY ("parent_id") REFERENCES "parents" ("id")',),
)
OTHERS = SQLTable("others", (Column("id", SqlType.INTEGER),), primary_key=("id",))


class FamilyHandler(SQLDataHandler):
    tables: ClassVar[tuple[SQLTable, ...]] = (PARENTS, CHILDREN)


class OtherHandler(SQLDataHandler):
    tables: ClassVar[tuple[SQLTable, ...]] = (OTHERS,)


class BoomError(Exception):
    pass


@pytest.fixture
def io(tmp_path: Path) -> SQLiteIO:
    return SQLiteIO(tmp_path / "test.db")


def _table_names(io: SQLiteIO) -> list[str]:
    frame = io.read(
        SQLTable(
            "sqlite_schema",
            (Column("type", SqlType.TEXT), Column("name", SqlType.TEXT)),
        ),
        where={"type": "table"},
    )
    return sorted(frame["name"])


def test_transaction_creates_the_tables(io: SQLiteIO) -> None:
    handler = FamilyHandler(io)
    with handler.transaction() as conn:
        io.insert(PARENTS, [{"id": 1}], conn=conn)
        io.insert(CHILDREN, [{"id": 1, "parent_id": 1}], conn=conn)
    assert _table_names(io) == ["children", "parents"]
    assert io.read(CHILDREN).to_dicts() == [{"id": 1, "parent_id": 1}]


def test_tables_are_rolled_back_with_the_writes(io: SQLiteIO) -> None:
    handler = FamilyHandler(io)
    with pytest.raises(BoomError), handler.transaction() as conn:
        io.insert(PARENTS, [{"id": 1}], conn=conn)
        raise BoomError
    assert _table_names(io) == []


def test_tables_are_created_once_after_a_commit(
    io: SQLiteIO, mocker: MockerFixture
) -> None:
    create_tables = mocker.spy(io, "create_tables")
    handler = FamilyHandler(io)
    for _ in range(3):
        with handler.transaction():
            pass
    assert create_tables.call_count == 1


def test_tables_are_created_again_after_a_rollback(
    io: SQLiteIO, mocker: MockerFixture
) -> None:
    create_tables = mocker.spy(io, "create_tables")
    handler = FamilyHandler(io)
    with pytest.raises(BoomError), handler.transaction():
        raise BoomError
    with handler.transaction() as conn:
        io.insert(PARENTS, [{"id": 1}], conn=conn)
    assert create_tables.call_count == 2
    assert _table_names(io) == ["children", "parents"]


def test_nested_transaction_creates_the_tables_again_until_its_own_commits(
    io: SQLiteIO, mocker: MockerFixture
) -> None:
    create_tables = mocker.spy(io, "create_tables")
    handler = FamilyHandler(io)
    # the outer transaction rolls back the tables created in the nested one,
    # so the handler can't skip them afterwards
    with pytest.raises(BoomError), io.transaction() as conn:
        with handler.transaction(conn):
            pass
        raise BoomError
    assert _table_names(io) == []
    with io.transaction() as conn, handler.transaction(conn):
        pass
    with handler.transaction():
        pass
    with handler.transaction():
        pass
    assert create_tables.call_count == 3


def test_handlers_share_a_transaction(io: SQLiteIO) -> None:
    family, others = FamilyHandler(io), OtherHandler(io)
    with pytest.raises(BoomError), family.transaction() as conn:
        io.insert(PARENTS, [{"id": 1}], conn=conn)
        with others.transaction(conn) as conn:
            io.insert(OTHERS, [{"id": 1}], conn=conn)
        raise BoomError
    assert _table_names(io) == []
    with family.transaction() as conn:
        io.insert(PARENTS, [{"id": 1}], conn=conn)
        with others.transaction(conn) as conn:
            io.insert(OTHERS, [{"id": 1}], conn=conn)
    assert io.read(PARENTS).to_dicts() == [{"id": 1}]
    assert io.read(OTHERS).to_dicts() == [{"id": 1}]


def test_repr(io: SQLiteIO) -> None:
    assert repr(FamilyHandler(io)) == f"FamilyHandler(io={io})"
