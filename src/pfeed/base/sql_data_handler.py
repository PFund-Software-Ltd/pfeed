from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar

if TYPE_CHECKING:
    from collections.abc import Generator

    from pfeed.io.sql_io import Connection, SqlIO, SqlTable

from contextlib import contextmanager


# NOTE: doesn't subclass BaseDataHandler, which is a dataset handler (DatasetKey, partitions, frames),
# just as SqlIO doesn't subclass BaseIO; it borrows its concept: domain logic between data models and an IO.
class SqlDataHandler:
    """Domain logic between SQL data models (rows, see SqlDataModel) and a SqlIO.

    Bound to the IO only, not to one data model: like a table, it manages many rows,
    e.g. it allocates a new row's key before the row exists, and it can own several tables
    written together, e.g. trades and positions.
    Owns the tables (their schema); the IO owns the database and how rows are stored in it.
    """

    # every table the handler reads or writes, parents before children (see SqlIO.create_tables())
    tables: ClassVar[tuple[SqlTable, ...]]

    def __init__(self, io: SqlIO):
        self._io = io
        # set once a transaction of the handler's own has committed with the tables in it
        self._tables_created = False

    @property
    def io(self) -> SqlIO:
        return self._io

    @contextmanager
    def transaction(self, conn: Connection | None = None) -> Generator[Connection]:
        """Yields a connection in a transaction where the handler's tables exist.

        Given `conn` (from an outer transaction(), of this or another handler), runs in a savepoint of it,
        so several handlers' writes commit or roll back together.
        Tables are created in the same transaction as the writes, so a new database never holds half of them.
        Once a transaction of the handler's own (no `conn`) has committed, they aren't created again,
        so a handler kept alive (e.g. one per session) skips it on later writes.
        """
        with self._io.transaction(conn) as tx_conn:
            if not self._tables_created:
                self._io.create_tables(self.tables, conn=tx_conn)
            yield tx_conn
        # only an outer transaction is committed here: a savepoint can still be rolled back with its outer one
        if conn is None:
            self._tables_created = True

    def __repr__(self) -> str:
        return f"{type(self).__name__}(io={self._io})"
