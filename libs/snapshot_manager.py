import logging
from datetime import datetime, timezone

import pyarrow as pa

from libs.table import IcebergTable

logger = logging.getLogger(__name__)


class SnapshotManager:
    """Inspect snapshot history, time travel, rollback, and manage tags and branches."""
    def __init__(self, table: IcebergTable):
        self._table = table

    def list_snapshots(self):
        snapshots = self._table.snapshots()
        history = self._table.history()
        print(f"\nSnapshots for '{self._table.name}':")
        print(f"{'Snapshot ID':<22} {'Parent ID':<22} {'Timestamp':<30} {'Operation':<15}")
        print("-" * 90)
        for snap in snapshots:
            row = next((h for h in history if h.snapshot_id == snap.snapshot_id), None)
            ts = datetime.fromtimestamp(row.timestamp_ms / 1000).strftime("%Y-%m-%d %H:%M:%S") if row else "N/A"
            parent = snap.parent_snapshot_id or -1
            op = snap.summary.operation if hasattr(snap.summary, "operation") else "N/A"
            print(f"{snap.snapshot_id:<22} {parent:<22} {ts:<30} {op:<15}")
        return snapshots

    def current_snapshot(self):
        snap = self._table.current_snapshot()
        if snap:
            print(f"Current snapshot: {snap.snapshot_id}")
        return snap

    def time_travel(self, snapshot_id: int) -> pa.Table:
        logger.info("Time-travelling to snapshot %d", snapshot_id)
        return self._table.scan(snapshot_id=snapshot_id)

    def rollback_to_snapshot(self, snapshot_id: int):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.rollback_to_snapshot(snapshot_id=snapshot_id)
        logger.info("Rolled back '%s' to snapshot %d", self._table.name, snapshot_id)

    def rollback_to_timestamp(self, timestamp: datetime):
        ts_ms = int(timestamp.replace(tzinfo=timezone.utc).timestamp() * 1000)
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.rollback_to_timestamp(timestamp_ms=ts_ms)
        logger.info("Rolled back '%s' to timestamp %s", self._table.name, timestamp)

    def create_tag(self, snapshot_id: int, tag_name: str):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.create_tag(snapshot_id=snapshot_id, tag_name=tag_name)
        logger.info("Tag '%s' created on snapshot %d", tag_name, snapshot_id)

    def create_branch(self, snapshot_id: int, branch_name: str):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.create_branch(snapshot_id=snapshot_id, branch_name=branch_name)
        logger.info("Branch '%s' created on snapshot %d", branch_name, snapshot_id)

    def remove_tag(self, tag_name: str):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.remove_tag(tag_name=tag_name)
        logger.info("Tag '%s' removed", tag_name)

    def remove_branch(self, branch_name: str):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.remove_branch(branch_name=branch_name)
        logger.info("Branch '%s' removed", branch_name)

    def set_current_snapshot(self, snapshot_id: int):
        with self._table.pyiceberg_table.manage_snapshots() as ms:
            ms.set_current_snapshot(snapshot_id=snapshot_id)
        logger.info("Current snapshot set to %d for '%s'", snapshot_id, self._table.name)
