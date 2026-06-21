import os
from pyiceberg.catalog import load_catalog
import pyarrow as pa
from datetime import datetime
import duckdb

# 1. Connect back to our existing local Iceberg warehouse
warehouse_path = os.path.abspath("./local_warehouse")
catalog = load_catalog(
    "local",
    **{
        "type": "sql",
        "uri": f"sqlite:///{os.path.join(warehouse_path, 'pyiceberg_catalog.db')}",
        "warehouse": f"file://{warehouse_path}",
    }
)

# 2. Load our existing table
table = catalog.load_table("iot.sensor_data")

# 3. Append a brand new row (This creates Snapshot 2)
# FIX: Added () to table.schema() to ensure it evaluates correctly
data_v2 = pa.Table.from_pydict({
    "device_id": [9999],
    "status": ["CRITICAL"],
    "timestamp": [datetime.now()]
}, schema=table.schema().as_arrow())

print("Writing Snapshot 2 (Adding Device 9999)...")
table.append(data_v2)

# 4. Initialize DuckDB to query our data layers
con = duckdb.connect()

# Fetch the absolute current state of the table
print("\n--- 🟢 Current State of the Table (Snapshot 2) ---")
con.register("current_table", table.scan().to_arrow())
print(con.execute("SELECT * FROM current_table").df())

# 5. Extract the historical Snapshot IDs from Iceberg's metadata tree
history = table.history()
snapshot_1_id = history[0].snapshot_id
snapshot_2_id = history[1].snapshot_id

print(f"\n[Metadata Check] Found Snapshot 1 ID: {snapshot_1_id}")
print(f"[Metadata Check] Found Snapshot 2 ID: {snapshot_2_id}")

# 6. TIME TRAVEL: Force the query engine to read the tree starting at Snapshot 1
print("\n--- ⏳ Time Travelling back to Snapshot 1 (Device 9999 should disappear) ---")
con.register("old_table", table.scan(snapshot_id=snapshot_1_id).to_arrow())
print(con.execute("SELECT * FROM old_table").df())
