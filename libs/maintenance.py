import logging
from datetime import datetime, timedelta, timezone

from pyiceberg.table.update.snapshot import ExpireSnapshots
from pyiceberg.table import Transaction

from libs.table import IcebergTable

logger = logging.getLogger(__name__)


class MaintenanceManager:
    """Expire snapshots and manage table properties."""
    def __init__(self, table: IcebergTable):
        self._table = table

    def expire_snapshots_by_age(self, older_than_days: int = 7):
        cutoff = datetime.now(timezone.utc) - timedelta(days=older_than_days)
        tx = Transaction(self._table.pyiceberg_table, autocommit=True)
        with ExpireSnapshots(tx) as es:
            es.older_than(cutoff)
        logger.info("Expired snapshots older than %d days from '%s'", older_than_days, self._table.name)

    def expire_snapshots_by_ids(self, snapshot_ids: list[int]):
        tx = Transaction(self._table.pyiceberg_table, autocommit=True)
        with ExpireSnapshots(tx) as es:
            for sid in snapshot_ids:
                es.by_id(sid)
        logger.info("Expired %d specific snapshots from '%s'", len(snapshot_ids), self._table.name)

    def set_table_properties(self, props: dict):
        with self._table.pyiceberg_table.transaction() as tx:
            tx.set_properties(**props)
        logger.info("Properties set on '%s': %s", self._table.name, props)

    def remove_table_properties(self, keys: list[str]):
        with self._table.pyiceberg_table.transaction() as tx:
            tx.remove_properties(*keys)
        logger.info("Properties removed from '%s': %s", self._table.name, keys)

    def get_table_properties(self) -> dict[str, str]:
        return dict(self._table.properties)
