import logging

import duckdb
import polars as pl
import pyarrow as pa

logger = logging.getLogger(__name__)


class QueryEngine:
    def __init__(self):
        self._con = duckdb.connect()
        self._views = set()

    def register_table(self, name: str, table: pa.Table):
        self._con.register(name, table)
        self._views.add(name)

    def unregister(self, name: str):
        if name in self._views:
            self._con.unregister(name)
            self._views.discard(name)

    def sql(self, query: str):
        logger.debug("Executing SQL: %s", query)
        return self._con.execute(query)

    def show(self, query: str):
        result = self.sql(query)
        df = pl.from_arrow(result.fetch_arrow_table())
        print(df.to_string(index=False))
        return result

    def fetch_pl(self, query: str) -> pl.DataFrame:
        result = self.sql(query)
        return pl.from_arrow(result.fetch_arrow_table())

    def fetch_pa(self, query: str) -> pa.Table:
        result = self.sql(query)
        return result.fetch_arrow_table()

    def close(self):
        self._con.close()
        logger.info("QueryEngine closed")
