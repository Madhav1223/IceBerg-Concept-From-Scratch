import logging
from typing import Any, Optional

import pyarrow as pa
from pyiceberg.table import Table as PyIcebergTable
from pyiceberg.partitioning import PartitionSpec


logger = logging.getLogger(__name__)


class IcebergTable:
    """Wrapper around a pyiceberg Table for reading, writing, and metadata access."""
    def __init__(self, table: PyIcebergTable):
        self._table = table

    # -- Properties ----------------------------------------------------------
    @property
    def name(self) -> str:
        return str(self._table.name())

    @property
    def location(self) -> str:
        return str(self._table.location())

    @property
    def properties(self) -> dict[str, str]:
        return self._table.properties

    @property
    def partition_spec(self) -> PartitionSpec:
        return self._table.spec()

    @property
    def metadata_location(self) -> str:
        return self._table.metadata_location

    # -- Data writes ---------------------------------------------------------
    def _log_snap(self, snap, msg):
        sid = snap.snapshot_id if snap else "?"
        meta = self._table.metadata_location
        op = snap.summary.operation.value if snap and hasattr(snap.summary, "operation") else "?"
        ar = snap.summary.get("added-records", "?") if snap else "?"
        dr = snap.summary.get("deleted-records", "?") if snap else "?"
        af = snap.summary.get("added-data-files", "?") if snap else "?"
        df = snap.summary.get("deleted-data-files", "?") if snap else "?"
        logger.info(
            "%s | snapshot=%s op=%s metadata=%s +rec=%s -rec=%s +files=%s -files=%s",
            msg, sid, op, meta, ar, dr, af, df,
        )

    def append(self, data: pa.Table):
        self._table.append(data)
        self._log_snap(self._table.current_snapshot(), f"Appended to '{self.name}'")

    def overwrite(self, data: pa.Table):
        self._table.overwrite(data)
        self._log_snap(self._table.current_snapshot(), f"Overwrote '{self.name}'")

    def delete(self, delete_filter: str):
        self._table.delete(delete_filter=delete_filter)
        self._log_snap(self._table.current_snapshot(), f"Deleted from '{self.name}' filter={delete_filter}")

    # -- Data reads ----------------------------------------------------------
    def scan(self, snapshot_id: Optional[int] = None) -> pa.Table:
        result = self._table.scan(snapshot_id=snapshot_id).to_arrow()
        snap = self.current_snapshot()
        logger.debug(
            "Scanned %d rows from '%s' | snapshot=%s metadata=%s",
            result.num_rows, self.name,
            snap.snapshot_id if snap and snapshot_id is None else (snapshot_id or "?"),
            self._table.metadata_location,
        )
        return result

    def scan_with_filter(self, expression: Any) -> pa.Table:
        return self._table.scan(row_filter=expression).to_arrow()

    # -- Schema --------------------------------------------------------------
    def schema(self):
        return self._table.schema()

    def schemas(self):
        return self._table.schemas()

    # -- Snapshots / History -------------------------------------------------
    def history(self):
        return self._table.history()

    def current_snapshot(self):
        return self._table.current_snapshot()

    def snapshots(self):
        return self._table.snapshots()

    def snapshot_by_id(self, snapshot_id: int):
        return self._table.snapshot_by_id(snapshot_id)

    # -- Transaction helpers for advanced ops --------------------------------
    def transaction(self):
        return self._table.transaction()

    def update_schema(self):
        return self._table.update_schema()

    def update_spec(self):
        return self._table.update_spec()

    def manage_snapshots(self):
        return self._table.manage_snapshots()

    # -- Raw access (for advanced use) ---------------------------------------
    @property
    def pyiceberg_table(self) -> PyIcebergTable:
        return self._table
