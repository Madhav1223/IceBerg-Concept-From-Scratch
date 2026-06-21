import os
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, LongType, StringType, TimestampType
import pyarrow as pa
from datetime import datetime
COUNTRIES = ["USA", "Canada", "UK", "Germany", "France", "Australia", "India", "China", "Japan", "Brazil"]
# 1. Setup a local folder to act as our Data Lake warehouse
warehouse_path = os.path.abspath("./local_warehouse")
os.makedirs(warehouse_path, exist_ok=True)

# 2. Initialize a local Iceberg catalog using an SQLite backend
catalog = load_catalog(
    "local",
    **{
        "type": "sql",
        "uri": f"sqlite:///{os.path.join(warehouse_path, 'pyiceberg_catalog.db')}",
        "warehouse": f"file://{warehouse_path}",
    }
)

# 3. Define the Table Schema
schema = Schema(
    NestedField(field_id=1, name="device_id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="status", field_type=StringType(), required=True),
    NestedField(field_id=3, name="timestamp", field_type=TimestampType(), required=True)
)

schema_2 = Schema(
    NestedField(field_id=1, name="user_id", field_type=LongType(), required=True),
    NestedField(field_id=2, name="email", field_type=StringType(), required=True),
    NestedField(field_id=3, name="country", field_type=StringType(), required=True),
    NestedField(field_id=4, name="created_at", field_type=TimestampType(), required=True)
)
# 4. Create the table inside a namespace (database) named 'iot'
namespace = "iot"
table_name = f"{namespace}.sensor_data"
table_name_2 = f"{namespace}.user_data"

# Clean up table if it already exists from a previous bad run
try:
    catalog.drop_table(table_name)
    catalog.drop_table(table_name_2)    
except Exception:
    catalog.create_namespace_if_not_exists(namespace)

table = catalog.create_table(table_name, schema=schema)
table_2 = catalog.create_table(table_name_2, schema=schema_2)

# 5. Write some initial data (This will become Snapshot 1)
# FIX: Added () to table.schema() to fix the AttributeError
data_v1 = pa.Table.from_pydict({
    "device_id": [1001, 5002],
    "status": ["OK", "ERROR"],
    "timestamp": [datetime.now(), datetime.now()]
}, schema=table.schema().as_arrow())

# write 500 dummy data to table2 using for loop to create more snapshots and small files
for i in range(500):
    data_v2 = pa.Table.from_pydict({
        "user_id": [i],
        "email": [f"user{i}@example.com"],
        "country": [COUNTRIES[i % len(COUNTRIES)]],
        "created_at": [datetime.now()]
    }, schema=table_2.schema().as_arrow())
    table_2.append(data_v2)

print("Writing Snapshot 1...")
table.append(data_v1)
print("\n🎉 Success! Snapshot 1 written.")
print("Open your file manager and look inside the brand new 'local_warehouse' folder.")
