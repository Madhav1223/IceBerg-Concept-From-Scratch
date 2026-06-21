import logging
from typing import Optional

from pyiceberg.types import IcebergType

from libs.table import IcebergTable

logger = logging.getLogger(__name__)


class SchemaManager:
    """Add, drop, rename, and update columns on an Iceberg table."""
    def __init__(self, table: IcebergTable):
        self._table = table

    def show_schema(self):
        schema = self._table.schema()
        print(str(schema))
        return schema

    def add_column(
        self,
        name: str,
        field_type: IcebergType,
        required: bool = False,
        doc: Optional[str] = None,
    ):
        with self._table.pyiceberg_table.update_schema() as update:
            update.add_column(path=name, field_type=field_type, required=required, doc=doc)
        logger.info("Column '%s' added to '%s'", name, self._table.name)

    def drop_column(self, name: str):
        with self._table.pyiceberg_table.update_schema() as update:
            update.delete_column(path=name)
        logger.info("Column '%s' dropped from '%s'", name, self._table.name)

    def rename_column(self, old_name: str, new_name: str):
        with self._table.pyiceberg_table.update_schema() as update:
            update.rename_column(path_from=old_name, new_name=new_name)
        logger.info("Column '%s' renamed to '%s' in '%s'", old_name, new_name, self._table.name)

    def update_column_type(self, name: str, new_type: IcebergType, required: Optional[bool] = None):
        with self._table.pyiceberg_table.update_schema() as update:
            update.update_column(path=name, field_type=new_type, required=required)
        logger.info("Column '%s' type updated in '%s'", name, self._table.name)

    def make_column_optional(self, name: str):
        with self._table.pyiceberg_table.update_schema() as update:
            update.make_column_optional(path=name)
        logger.info("Column '%s' made optional in '%s'", name, self._table.name)
