import logging

from libs.table import IcebergTable

logger = logging.getLogger(__name__)


class PartitionManager:
    """Add, remove, and rename partition fields on an Iceberg table."""
    def __init__(self, table: IcebergTable):
        self._table = table

    def list_partitions(self):
        spec = self._table.partition_spec
        schema = self._table.schema()
        print(f"Partition spec fields for '{self._table.name}':")
        if not spec.fields:
            print("  (unpartitioned)")
        for field in spec.fields:
            source_col = next((f.name for f in schema.fields if f.field_id == field.source_id), str(field.source_id))
            print(f"  {field.field_id}: name={field.name}  source={source_col}  transform={field.transform}")
        return spec.fields

    def add_partition(self, source_column: str, transform: str = "identity", partition_name: str = None):
        with self._table.pyiceberg_table.update_spec() as update:
            update.add_field(
                source_column_name=source_column,
                transform=transform,
                partition_field_name=partition_name,
            )
        logger.info("Partition added on '%s' via %s(%s)", self._table.name, transform, source_column)

    def remove_partition(self, field_name: str):
        with self._table.pyiceberg_table.update_spec() as update:
            update.remove_field(name=field_name)
        logger.info("Partition field '%s' removed from '%s'", field_name, self._table.name)

    def rename_partition_field(self, old_name: str, new_name: str):
        with self._table.pyiceberg_table.update_spec() as update:
            update.rename_field(name=old_name, new_name=new_name)
        logger.info("Partition field renamed '%s' -> '%s'", old_name, new_name)
