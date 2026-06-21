"""
Iceberg from Scratch — Educational Demo
=========================================
Teaches Apache Iceberg concepts through a live, class-based implementation.

Chapters:
  1. Setup & Basics       — catalog, namespace, schema, table creation
  2. Write Data           — append, overwrite, snapshot creation
  3. Read & Query         — scan, DuckDB SQL, filtered scans
  4. Schema Evolution     — add / rename / drop columns
  5. Partition Evolution  — add / remove / list partition fields
  6. Snapshots & Time Travel — history, time travel, rollback
  7. Advanced Operations  — tags, branches, rename table, properties
  8. Maintenance          — expire snapshots
"""

import logging
import os
import shutil
import sys

from pyiceberg.types import StringType, IntegerType, BooleanType, DoubleType

from libs import (
    IcebergCatalog,
    SchemaManager,
    PartitionManager,
    SnapshotManager,
    MaintenanceManager,
    DataGenerator,
    DisplayHelper,
)
from helpers import QueryEngine
from logger_config import setup_logging

setup_logging()
logger = logging.getLogger(__name__)

WAREHOUSE = os.path.abspath("./teaching_warehouse")
SCHEMA = "teaching"
SENSOR_TABLE = f"{SCHEMA}.sensors"
USER_TABLE = f"{SCHEMA}.users"


def pause():
    input("    --- Press Enter to continue ---")


def chapter_1_setup_basics(catalog: IcebergCatalog):
    """Create namespace, define schema, create first table."""

    DisplayHelper.chapter("Chapter 1 — Setup & Basics")

    # 1a. Create namespace (database equivalent)
    DisplayHelper.section("1a — Creating namespace")
    catalog.create_namespace(SCHEMA)
    print(f"    Namespace '{SCHEMA}' created.")
    print(f"    Namespaces in catalog: {catalog.list_namespaces()}")
    pause()

    # 1b. Define schema using pyiceberg types
    DisplayHelper.section("1b — Defining table schema")
    sensor_schema = DataGenerator.sensor_schema()
    print("    Schema defined:")
    print(f"    {sensor_schema}")
    pause()

    # 1c. Create the table
    DisplayHelper.section("1c — Creating table")
    table = catalog.create_table(SENSOR_TABLE, schema=sensor_schema)
    print(f"    Table '{table.name}' created at:")
    print(f"      {table.location}")
    print(f"    Initial properties: {table.properties}")

    # Also create a user table for later examples
    user_schema = DataGenerator.user_schema()
    catalog.create_table(USER_TABLE, schema=user_schema)
    print(f"    Table '{USER_TABLE}' created.")
    pause()


def chapter_2_write_data(catalog: IcebergCatalog):
    """Append data, create snapshots, understand the snapshot model."""

    DisplayHelper.chapter("Chapter 2 — Write Data & Snapshots")

    table = catalog.load_table(SENSOR_TABLE)
    arrow_schema = table.schema().as_arrow()
    sm = SnapshotManager(table)

    # 2a. First append — creates Snapshot 1
    DisplayHelper.section("2a — First data append (Snapshot 1)")
    data1 = DataGenerator.generate_sensor_data(10, arrow_schema)
    print(f"    Generated {data1.num_rows} sensor rows")
    table.append(data1)
    snap1 = table.current_snapshot()
    print(f"    Snapshot {snap1.snapshot_id} created with {data1.num_rows} rows")
    pause()

    # 2b. Second append — creates Snapshot 2
    DisplayHelper.section("2b — Second data append (Snapshot 2)")
    data2 = DataGenerator.generate_sensor_data(5, arrow_schema)
    table.append(data2)
    snap2 = table.current_snapshot()
    print(f"    Snapshot {snap2.snapshot_id} created with {data2.num_rows} rows")
    pause()

    # 2c. Show snapshot history
    DisplayHelper.section("2c — Viewing snapshot history")
    sm.list_snapshots()
    pause()

    # 2d. Overwrite (replaces all data)
    DisplayHelper.section("2d — Overwrite (replaces all data, Snapshot 3)")
    data3 = DataGenerator.generate_sensor_data(3, arrow_schema)
    table.overwrite(data3)
    snap3 = table.current_snapshot()
    print(f"    Snapshot {snap3.snapshot_id}: table now has 3 rows (replaced previous 15)")
    sm.list_snapshots()
    pause()


def chapter_3_read_query(catalog: IcebergCatalog):
    """Read data using scans and DuckDB SQL."""

    DisplayHelper.chapter("Chapter 3 — Read & Query")

    table = catalog.load_table(SENSOR_TABLE)
    qe = QueryEngine()

    # 3a. Full scan
    DisplayHelper.section("3a — Full table scan")
    full_data = table.scan()
    DisplayHelper.show("All rows", full_data)
    pause()

    # 3b. DuckDB SQL
    DisplayHelper.section("3b — SQL query via DuckDB")
    qe.register_table("sensors", full_data)
    qe.show("SELECT device_name, status, temperature, location FROM sensors ORDER BY temperature DESC")
    pause()

    # 3c. Aggregation queries
    DisplayHelper.section("3c — Aggregation queries")
    qe.show(
        """
        SELECT location,
               COUNT(*) AS readings,
               ROUND(AVG(temperature), 1) AS avg_temp,
               ROUND(AVG(humidity), 1) AS avg_humidity
        FROM sensors
        GROUP BY location
        ORDER BY avg_temp DESC
        """
    )

    qe.close()
    pause()


def chapter_4_schema_evolution(catalog: IcebergCatalog):
    """Add, rename, and drop columns — schema evolution in action."""

    DisplayHelper.chapter("Chapter 4 — Schema Evolution")

    table = catalog.load_table(SENSOR_TABLE)
    sm = SchemaManager(table)

    # 4a. Show current schema
    DisplayHelper.section("4a — Current schema")
    sm.show_schema()
    pause()

    # 4b. Add a new column
    DisplayHelper.section("4b — Adding a column ('battery_level')")
    sm.add_column("battery_level", DoubleType(), required=False)
    print("    Column 'battery_level' added.")
    sm.show_schema()
    pause()

    # 4c. Rename a column
    DisplayHelper.section("4c — Renaming column 'location' -> 'region'")
    sm.rename_column("location", "region")
    print("    Column 'location' renamed to 'region'.")
    sm.show_schema()
    pause()

    # 4d. Make a column optional
    DisplayHelper.section("4d — Making 'device_name' optional")
    sm.make_column_optional("device_name")
    print("    'device_name' is now optional.")
    pause()

    # 4e. Append data with new schema
    DisplayHelper.section("4e — Appending data with evolved schema")
    arrow_schema = table.schema().as_arrow()
    new_data = DataGenerator.generate_sensor_data(4, arrow_schema)
    table.append(new_data)
    print(f"    Appended {new_data.num_rows} rows (with 'region' column instead of 'location').")
    DisplayHelper.show("Data with evolved schema", table.scan())
    pause()

    # 4f. Drop column
    DisplayHelper.section("4f — Dropping column 'battery_level'")
    sm.drop_column("battery_level")
    print("    Column 'battery_level' dropped.")
    sm.show_schema()
    pause()


def chapter_5_partition_evolution(catalog: IcebergCatalog):
    """Add, list, and remove partition fields."""

    DisplayHelper.chapter("Chapter 5 — Partition Evolution")

    table = catalog.load_table(SENSOR_TABLE)
    pm = PartitionManager(table)

    # 5a. Show initial partition spec (should be unpartitioned)
    DisplayHelper.section("5a — Initial partition spec")
    pm.list_partitions()
    pause()

    # 5b. Add identity partition on region
    DisplayHelper.section("5b — Adding partition on 'region' (identity transform)")
    pm.add_partition("region", transform="identity", partition_name="region_partition")
    pm.list_partitions()

    print()
    print("    Iceberg insight: Partition evolution is metadata-only.")
    print("    Old data remains in old layout. New writes use the new spec.")
    pause()

    # 5c. Rename partition field
    DisplayHelper.section("5c — Renaming partition field")
    pm.rename_partition_field("region_partition", "region_bucket")
    pm.list_partitions()
    pause()

    # 5d. Remove partition
    DisplayHelper.section("5d — Removing partition field")
    pm.remove_partition("region_bucket")
    pm.list_partitions()
    print("    Partition removed. Future writes are unpartitioned again.")
    pause()


def chapter_6_snapshots_time_travel(catalog: IcebergCatalog):
    """History, time travel, rollback — the killer feature."""

    DisplayHelper.chapter("Chapter 6 — Snapshots & Time Travel")

    table = catalog.load_table(SENSOR_TABLE)
    sm = SnapshotManager(table)
    qe = QueryEngine()

    # 6a. Snapshot history
    DisplayHelper.section("6a — Full snapshot history")
    history = sm.list_snapshots()
    snapshots = list(table.snapshots())

    if len(snapshots) < 2:
        print("    Need at least 2 snapshots for this demo. Append more data first.")
        arrow_schema = table.schema().as_arrow()
        for i in range(3):
            data = DataGenerator.generate_sensor_data(2, arrow_schema)
            table.append(data)
        history = sm.list_snapshots()
        snapshots = list(table.snapshots())

    # Grab first and current snapshot IDs
    first_sid = snapshots[0].snapshot_id
    current_sid = snapshots[-1].snapshot_id
    pause()

    # 6b. Read current state
    DisplayHelper.section("6b — Current state")
    current_data = table.scan()
    qe.register_table("current_view", current_data)
    qe.show("SELECT COUNT(*) AS row_count FROM current_view")
    pause()

    # 6c. Time travel to first snapshot
    DisplayHelper.section("6c — Time travel back to first snapshot")
    print(f"    Travelling to snapshot ID = {first_sid}")
    old_data = sm.time_travel(first_sid)
    qe.register_table("old_view", old_data)
    qe.show("SELECT COUNT(*) AS row_count_at_snapshot_1 FROM old_view")
    print("    (Row count is smaller — only data from first append)")
    pause()

    # 6d. Compare snapshots
    DisplayHelper.section("6d — Snapshot comparison")
    arrow_now = current_data
    arrow_then = old_data
    print(f"    Snapshot 1 rows:  {arrow_then.num_rows}")
    print(f"    Current rows:     {arrow_now.num_rows}")
    print(f"    Rows added:       {arrow_now.num_rows - arrow_then.num_rows}")
    pause()

    # 6e. Rollback (demonstrate, then roll forward)
    DisplayHelper.section("6e — Rollback to first snapshot")
    print(f"    Rolling back to snapshot {first_sid}...")
    sm.rollback_to_snapshot(first_sid)
    rolled_back = table.scan()
    qe.register_table("rolled_view", rolled_back)
    qe.show("SELECT COUNT(*) AS row_count_after_rollback FROM rolled_view")
    print("    Table is now back at snapshot 1 state.")
    pause()

    # Roll forward to the latest snapshot using set_current_snapshot
    # (rollback_to_snapshot only goes to ancestors; set_current_snapshot can jump to any snapshot)
    DisplayHelper.section("6f — Restoring to latest snapshot")
    print(f"    Setting current snapshot to {current_sid}...")
    sm.set_current_snapshot(current_sid)
    restored = table.scan()
    qe.register_table("restored_view", restored)
    qe.show("SELECT COUNT(*) AS row_count_after_restore FROM restored_view")
    print("    Table restored to latest state.")

    qe.close()
    pause()


def chapter_7_advanced(catalog: IcebergCatalog):
    """Tags, branches, rename table, properties."""

    DisplayHelper.chapter("Chapter 7 — Advanced Operations")

    table = catalog.load_table(SENSOR_TABLE)
    sm = SnapshotManager(table)
    mm = MaintenanceManager(table)

    # 7a. Tag a snapshot
    DisplayHelper.section("7a — Tagging the current snapshot")
    snap = table.current_snapshot()
    if snap:
        sm.create_tag(snap.snapshot_id, "release-1.0")
        print(f"    Tag 'release-1.0' -> snapshot {snap.snapshot_id}")
    print(f"    Table refs: {table.pyiceberg_table.refs()}")
    pause()

    # 7b. Create a branch
    DisplayHelper.section("7b — Creating a branch")
    if snap:
        sm.create_branch(snap.snapshot_id, "experimental")
        print(f"    Branch 'experimental' -> snapshot {snap.snapshot_id}")
    print(f"    Table refs: {table.pyiceberg_table.refs()}")
    pause()

    # 7c. Table properties
    DisplayHelper.section("7c — Managing table properties")
    print("    Current properties:", mm.get_table_properties())
    mm.set_table_properties({"description": "Sensor data for teaching", "owner": "iceberg-course"})
    print("    Updated properties:", mm.get_table_properties())
    pause()

    # 7d. Rename table
    DisplayHelper.section("7d — Renaming table")
    alt_name = f"{SCHEMA}.sensors_backup"
    if catalog.table_exists(alt_name):
        catalog.drop_table(alt_name)
    catalog.rename_table(SENSOR_TABLE, alt_name)
    print(f"    Table renamed: '{SENSOR_TABLE}' -> '{alt_name}'")

    # Rename back
    catalog.rename_table(alt_name, SENSOR_TABLE)
    print(f"    Table renamed back: '{alt_name}' -> '{SENSOR_TABLE}'")

    # Clean up tags/branches
    sm.remove_tag("release-1.0")
    sm.remove_branch("experimental")
    print("    Cleaned up tags and branches.")
    pause()


def chapter_8_maintenance(catalog: IcebergCatalog):
    """Expire snapshots, manage properties, warehouse inspection."""

    DisplayHelper.chapter("Chapter 8 — Maintenance")

    table = catalog.load_table(SENSOR_TABLE)
    mm = MaintenanceManager(table)
    sm = SnapshotManager(table)

    # 8a. Inspect snapshot list
    DisplayHelper.section("8a — Snapshot inventory")
    sm.list_snapshots()
    pause()

    # 8b. Warehouse metadata layout
    DisplayHelper.section("8b — Warehouse metadata layout")
    DisplayHelper.inspect_warehouse(WAREHOUSE)
    pause()

    # 8c. Remove properties we set earlier
    DisplayHelper.section("8c — Removing custom properties")
    print("    Before:", mm.get_table_properties())
    mm.remove_table_properties(["description", "owner"])
    print("    After:", mm.get_table_properties())
    pause()

    # 8d. Expire old snapshots (older than 100 years — effectively none,
    #     demonstrating the API without losing data)
    DisplayHelper.section("8d — Expire snapshots API demo")
    mm.expire_snapshots_by_age(older_than_days=36500)
    print("    ExpireSnapshots API called (cutoff=100yr — no real expiration).")
    sm.list_snapshots()
    pause()


def cleanup(catalog: IcebergCatalog):
    """Drop tables and namespace to leave a clean state."""
    DisplayHelper.chapter("Cleanup")
    for tbl in [SENSOR_TABLE, USER_TABLE]:
        if catalog.table_exists(tbl):
            catalog.drop_table(tbl)
            print(f"    Dropped '{tbl}'")
    if SCHEMA in [ns[0] if isinstance(ns, tuple) else ns for ns in catalog.list_namespaces()]:
        catalog.drop_namespace(SCHEMA)
        print(f"    Dropped namespace '{SCHEMA}'")

    if os.path.isdir(WAREHOUSE):
        shutil.rmtree(WAREHOUSE)
        print(f"    Removed warehouse '{WAREHOUSE}'")

    print()
    print("    All clean. Re-run main.py to start fresh.")


def main():
    DisplayHelper.chapter("Iceberg from Scratch — Teaching Demo")
    print("  This demo teaches Apache Iceberg concepts step by step.")
    print("  Each chapter builds on the previous one.")
    print()

    # Initialise catalog
    catalog = IcebergCatalog(name="teaching", warehouse_path=WAREHOUSE)

    # Run through chapters
    chapter_1_setup_basics(catalog)
    pause()
    chapter_2_write_data(catalog)
    pause()
    chapter_3_read_query(catalog)
    pause()
    chapter_4_schema_evolution(catalog)
    pause()
    chapter_5_partition_evolution(catalog)
    pause()
    chapter_6_snapshots_time_travel(catalog)
    pause()
    chapter_7_advanced(catalog)
    pause()
    chapter_8_maintenance(catalog)

    # Cleanup
    cleanup(catalog)

    DisplayHelper.chapter("Demo Complete")
    print("  You've learned: ")
    print("   1. Iceberg catalog, namespaces, schemas, tables")
    print("   2. Append, overwrite, and the snapshot model")
    print("   3. Reading data with scans and DuckDB SQL")
    print("   4. Schema evolution (add, rename, drop columns)")
    print("   5. Partition evolution (add, rename, remove partitions)")
    print("   6. Snapshots, time travel, and rollback")
    print("   7. Tags, branches, properties, and table rename")
    print("   8. Maintenance — expire snapshots, inspect warehouse")
    print()
    print("  Check logs/iceberg.log for the detailed audit trail.")


if __name__ == "__main__":
    main()
