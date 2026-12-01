from __future__ import annotations

from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    ClassVar,
    Literal,
    Self,
    Union,
    get_args,
    get_origin,
)

if TYPE_CHECKING:
    import polars as pl

import datetime
import enum
import json
import types
import uuid

from pydantic import AwareDatetime, BaseModel, ConfigDict

from pfeed.io.sql_io import Column, Index, SqlTable, SqlType


def _unwrap(annotation: Any) -> tuple[Any, bool]:
    """Returns the annotation without Annotated and None, and whether it allows None."""
    nullable = False
    while True:
        origin = get_origin(annotation)
        if origin is Annotated:
            annotation = get_args(annotation)[0]
        elif origin in (Union, types.UnionType):
            args = [arg for arg in get_args(annotation) if arg is not types.NoneType]
            if len(args) != 1:
                raise TypeError(
                    f"unions of several types aren't supported, got {annotation!r}"
                )
            nullable = True
            annotation = args[0]
        else:
            return annotation, nullable


def _to_sql_type(annotation: Any) -> SqlType:
    # pydantic's AwareDatetime isn't a datetime subclass, it only validates as one
    if annotation is AwareDatetime:
        return SqlType.TIMESTAMP
    origin = get_origin(annotation)
    if origin is Literal:
        values = get_args(annotation)
        if all(isinstance(value, str) for value in values):
            return SqlType.TEXT
        if all(
            isinstance(value, int) and not isinstance(value, bool) for value in values
        ):
            return SqlType.INTEGER
        raise TypeError(
            f"Literal values must be all str or all int, got {annotation!r}"
        )
    if origin in (dict, list):
        return SqlType.JSON
    if not isinstance(annotation, type):
        raise TypeError(f"no SqlType for {annotation!r}")
    # SqlIO requires timezone-aware timestamps, a plain datetime field would only fail when written
    if issubclass(annotation, datetime.datetime):
        raise TypeError(
            f"use pydantic.AwareDatetime for timestamps, got {annotation!r}"
        )
    # a StrEnum is stored as its str value, other enums would be read back as bare values
    if issubclass(annotation, enum.Enum) and not issubclass(annotation, str):
        raise TypeError(f"only StrEnum is supported, got {annotation!r}")
    # bool before int: bool is a subclass of int
    for python_type, sql_type in (
        (bool, SqlType.BOOLEAN),
        (int, SqlType.INTEGER),
        (float, SqlType.FLOAT),
        (str, SqlType.TEXT),
        (uuid.UUID, SqlType.UUID),
        (datetime.date, SqlType.DATE),
        (bytes, SqlType.BLOB),
        (dict, SqlType.JSON),
        (list, SqlType.JSON),
    ):
        if issubclass(annotation, python_type):
            return sql_type
    raise TypeError(f"no SqlType for {annotation!r}")


class SqlDataModel(BaseModel):
    """A row of a SQL table: its fields are the columns, and its table is derived from them.

    e.g.
        class Fund(SqlDataModel):
            table_name: ClassVar[str] = "funds"
            primary_key: ClassVar[tuple[str, ...]] = ("fund_id",)

            fund_id: UUID
            name: str
            created_at: AwareDatetime
            note: str | None = None

        io.create_tables([Fund.table])
        io.insert(Fund.table, [fund.to_row()])
        funds = Fund.from_frame(io.read(Fund.table))

    Field types and their SqlTypes:
        bool -> BOOLEAN, int -> INTEGER, float -> FLOAT, str / StrEnum / Literal of str -> TEXT,
        Literal of int -> INTEGER, UUID -> UUID, pydantic.AwareDatetime -> TIMESTAMP, date -> DATE,
        bytes -> BLOB, dict / list -> JSON.
    A field is nullable if its type allows None. Columns are named after the fields, not their aliases.
    A model without table_name declares no table, e.g. a base for other models.
    """

    model_config = ConfigDict(extra="forbid")

    table_name: ClassVar[str]
    primary_key: ClassVar[tuple[str, ...]] = ()
    # inserted into the SQL as they are: from code only, see Table
    constraints: ClassVar[tuple[str, ...]] = ()
    indexes: ClassVar[tuple[Index, ...]] = ()
    # derived once, when the class is defined, so an invalid model fails at import
    table: ClassVar[SqlTable]

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        if not hasattr(cls, "table_name"):
            return
        columns: list[Column] = []
        for name, field in cls.model_fields.items():
            try:
                annotation, nullable = _unwrap(field.annotation)
                sql_type = _to_sql_type(annotation)
            except TypeError as e:
                raise TypeError(f"{cls.__name__}.{name}: {e}") from e
            columns.append(Column(name, sql_type, nullable=nullable))
        cls.table = SqlTable(
            name=cls.table_name,
            columns=tuple(columns),
            primary_key=cls.primary_key,
            constraints=cls.constraints,
            indexes=cls.indexes,
        )

    def to_row(self) -> dict[str, Any]:
        """The row to write, keyed by column name. Values stay Python objects (e.g. UUID), SqlIO checks and encodes them."""
        # include: leaves out computed fields, which aren't columns
        return self.model_dump(include=set(type(self).model_fields))

    @classmethod
    def from_frame(cls, frame: pl.DataFrame) -> list[Self]:
        """The models of the rows read by SqlIO.read()."""
        # SqlIO reads JSON columns as text
        json_columns = [
            column.name for column in cls.table.columns if column.type == SqlType.JSON
        ]
        models: list[Self] = []
        for row in frame.iter_rows(named=True):
            for name in json_columns:
                if row.get(name) is not None:
                    row[name] = json.loads(row[name])
            models.append(cls.model_validate(row, by_name=True, by_alias=False))
        return models
