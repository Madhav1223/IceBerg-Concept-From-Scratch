import os
import logging
from typing import Optional

from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.table import Table as PyIcebergTable

from libs.table import IcebergTable

logger = logging.getLogger(__name__)


class IcebergCatalog:
    """Create, load, drop, and rename Iceberg tables through a SQL catalog."""
    def __init__(
        self,
        name: str = "local",
        warehouse_path: Optional[str] = None,
        uri: Optional[str] = None,
    ):
        self.name = name
        self.warehouse_path = warehouse_path or os.path.abspath("./local_warehouse")
        os.makedirs(self.warehouse_path, exist_ok=True)
        db_path = os.path.join(self.warehouse_path, "pyiceberg_catalog.db")
        self.uri = uri or f"sqlite:///{db_path}"

        self._catalog = load_catalog(
            name,
            **{
                "type": "sql",
                "uri": self.uri,
                "warehouse": f"file://{self.warehouse_path}",
            },
        )
        logger.info("Catalog initialised | warehouse=%s", self.warehouse_path)

    # ------------------------------------------------------------------
    # Namespaces
    # ------------------------------------------------------------------
    def create_namespace(self, namespace: str):
        self._catalog.create_namespace_if_not_exists(namespace)
        logger.info("Namespace '%s' ready", namespace)

    def drop_namespace(self, namespace: str):
        self._catalog.drop_namespace(namespace)
        logger.info("Namespace '%s' dropped", namespace)

    def list_namespaces(self):
        return self._catalog.list_namespaces()

    # ------------------------------------------------------------------
    # Tables
    # ------------------------------------------------------------------
    def create_table(
        self,
        table_name: str,
        schema: Schema,
        partition_spec: Optional[PartitionSpec] = None,
        properties: Optional[dict] = None,
    ) -> IcebergTable:
        ns = table_name.split(".")[0] if "." in table_name else None
        if ns:
            self.create_namespace(ns)
        tbl: PyIcebergTable = self._catalog.create_table(
            table_name,
            schema=schema,
            partition_spec=partition_spec or PartitionSpec(),
            properties=properties or {},
        )
        logger.info(
            "Table '%s' created | metadata=%s",
            table_name, tbl.metadata_location,
        )
        return IcebergTable(tbl)

    def load_table(self, table_name: str) -> IcebergTable:
        tbl = self._catalog.load_table(table_name)
        logger.debug(
            "Table '%s' loaded | metadata=%s snapshots=%d",
            table_name, tbl.metadata_location, len(list(tbl.snapshots())),
        )
        return IcebergTable(tbl)

    def drop_table(self, table_name: str):
        self._catalog.drop_table(table_name)
        logger.info("Table '%s' dropped", table_name)

    def table_exists(self, table_name: str) -> bool:
        try:
            self._catalog.load_table(table_name)
            return True
        except Exception:
            return False

    def list_tables(self, namespace: str):
        return self._catalog.list_tables(namespace)

    def rename_table(self, old_name: str, new_name: str):
        self._catalog.rename_table(old_name, new_name)
        logger.info("Table renamed '%s' -> '%s'", old_name, new_name)
