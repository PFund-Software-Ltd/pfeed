"""SqlDataModel tests: the table derived from the fields, and rows written and read back through SQLiteIO."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, ClassVar, Literal, Optional

if TYPE_CHECKING:
    from pathlib import Path

import datetime
import decimal
import enum
import uuid

import pytest
from pydantic import AwareDatetime, Field, computed_field

from pfeed.base.sql_data_model import SqlDataModel
from pfeed.io.sql_io import Column, Index, SQLTable, SqlType
from pfeed.io.sqlite_io import SQLiteIO


class Mode(enum.StrEnum):
    LIVE = "live"
    PAPER = "paper"


class Fund(SqlDataModel):
    table_name: ClassVar[str] = "funds"
    primary_key: ClassVar[tuple[str, ...]] = ("fund_id",)
    constraints: ClassVar[tuple[str, ...]] = ('UNIQUE ("name")',)
    indexes: ClassVar[tuple[Index, ...]] = (Index("funds_by_mode", ("mode",)),)

    fund_id: uuid.UUID
    name: str
    mode: Mode
    tier: Literal[1, 2, 3]
    is_active: bool
    leverage: float
    size: int
    created_at: AwareDatetime
    started_on: datetime.date
    tags: list[str]
    params: dict[str, float] | None = None
    logo: bytes | None = None
    note: Annotated[Optional[str], Field(max_length=100)] = None  # noqa: UP045


def _fund(**overrides: object) -> Fund:
    values: dict[str, object] = {
        "fund_id": uuid.uuid4(),
        "name": "alpha",
        "mode": Mode.LIVE,
        "tier": 2,
        "is_active": True,
        "leverage": 1.5,
        "size": 10,
        "created_at": datetime.datetime(2025, 1, 1, 8, tzinfo=datetime.UTC),
        "started_on": datetime.date(2025, 1, 1),
        "tags": ["x", "y"],
        "params": {"lev": 2.0},
        "logo": b"\x00\x01",
        "note": "hi",
    }
    values.update(overrides)
    return Fund.model_validate(values)


@pytest.fixture
def io(tmp_path: Path) -> SQLiteIO:
    io = SQLiteIO(tmp_path / "test.db")
    io.create_tables([Fund.table])
    return io


class TestTable:
    def test_derived_from_fields(self) -> None:
        assert Fund.table == SQLTable(
            "funds",
            (
                Column("fund_id", SqlType.UUID),
                Column("name", SqlType.TEXT),
                Column("mode", SqlType.TEXT),
                Column("tier", SqlType.INTEGER),
                Column("is_active", SqlType.BOOLEAN),
                Column("leverage", SqlType.FLOAT),
                Column("size", SqlType.INTEGER),
                Column("created_at", SqlType.TIMESTAMP),
                Column("started_on", SqlType.DATE),
                Column("tags", SqlType.JSON),
                Column("params", SqlType.JSON, nullable=True),
                Column("logo", SqlType.BLOB, nullable=True),
                Column("note", SqlType.TEXT, nullable=True),
            ),
            primary_key=("fund_id",),
            constraints=('UNIQUE ("name")',),
            indexes=(Index("funds_by_mode", ("mode",)),),
        )

    def test_model_without_table_name_has_no_table(self) -> None:
        class Base(SqlDataModel):
            created_at: AwareDatetime

        class Child(Base):
            table_name: ClassVar[str] = "children"
            child_id: int

        assert not hasattr(Base, "table")
        assert Child.table.column_names == ["created_at", "child_id"]

    def test_columns_are_named_after_fields_not_aliases(self) -> None:
        class Aliased(SqlDataModel):
            table_name: ClassVar[str] = "aliased"
            fund_id: int = Field(alias="fundId")

        assert Aliased.table.column_names == ["fund_id"]

    @pytest.mark.parametrize(
        "annotation",
        [
            datetime.datetime,  # naive timestamps would only fail when written
            int | str,
            Literal["a", 1],
            enum.IntEnum("Level", "LOW HIGH"),
            decimal.Decimal,
            set[int],
        ],
    )
    def test_unsupported_field_type_fails_at_definition(
        self, annotation: object
    ) -> None:
        with pytest.raises(TypeError, match=r"^Bad\.value: "):
            type(
                "Bad",
                (SqlDataModel,),
                {
                    "__annotations__": {
                        "table_name": ClassVar[str],
                        "value": annotation,
                    },
                    "table_name": "bad",
                },
            )

    def test_invalid_table_fails_at_definition(self) -> None:
        with pytest.raises(ValueError, match="has no columns"):

            class Bad(SqlDataModel):
                table_name: ClassVar[str] = "bad"
                primary_key: ClassVar[tuple[str, ...]] = ("missing",)
                value: int


class TestRows:
    def test_to_row_keeps_python_values(self) -> None:
        fund = _fund()
        row = fund.to_row()
        assert list(row) == Fund.table.column_names
        assert row["fund_id"] == fund.fund_id
        assert row["mode"] is Mode.LIVE
        assert row["created_at"] == fund.created_at

    def test_to_row_leaves_out_computed_fields(self) -> None:
        class WithComputed(SqlDataModel):
            table_name: ClassVar[str] = "with_computed"
            value: int

            @computed_field
            @property
            def double(self) -> int:
                return self.value * 2

        assert WithComputed(value=1).to_row() == {"value": 1}

    def test_round_trip(self, io: SQLiteIO) -> None:
        funds = [
            _fund(),
            _fund(name="beta", params=None, logo=None, note=None, tags=[]),
        ]
        io.insert(Fund.table, [fund.to_row() for fund in funds])
        assert Fund.from_frame(io.read(Fund.table)) == funds

    def test_round_trip_converts_timestamps_to_utc(self, io: SQLiteIO) -> None:
        hong_kong = datetime.timezone(datetime.timedelta(hours=8))
        created_at = datetime.datetime(2025, 1, 1, 8, tzinfo=hong_kong)
        io.insert(Fund.table, [_fund(created_at=created_at).to_row()])
        [fund] = Fund.from_frame(io.read(Fund.table))
        assert fund.created_at == created_at
        assert fund.created_at.utcoffset() == datetime.timedelta(0)

    def test_round_trip_with_aliases(self, tmp_path: Path) -> None:
        class Aliased(SqlDataModel):
            table_name: ClassVar[str] = "aliased"
            fund_id: int = Field(alias="fundId")

        io = SQLiteIO(tmp_path / "test.db")
        io.create_tables([Aliased.table])
        model = Aliased.model_validate({"fundId": 1})
        io.insert(Aliased.table, [model.to_row()])
        assert Aliased.from_frame(io.read(Aliased.table)) == [model]

    def test_from_frame_of_no_rows(self, io: SQLiteIO) -> None:
        assert Fund.from_frame(io.read(Fund.table)) == []
