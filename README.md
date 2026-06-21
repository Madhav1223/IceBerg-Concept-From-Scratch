# Iceberg from Scratch

A teaching toolkit for Apache Iceberg concepts, built on [pyiceberg](https://py.iceberg.apache.org/).
Two modes of operation: a step-by-step guided demo and an interactive SQL shell.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      User Interface                         │
│                                                             │
│   main.py (guided walkthrough)    sql_shell.py (SQL REPL)   │
└─────────────────────────┬───────────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────────┐
│                     Library (libs/)                          │
│                                                             │
│  IcebergCatalog  IcebergTable  SchemaManager                │
│  PartitionManager SnapshotManager MaintenanceManager        │
│  DataGenerator  DisplayHelper                                │
└─────────────────────────┬───────────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────────┐
│                   PyIceberg (SQL Catalog)                    │
│                                                             │
│  Schema  PartitionSpec  Snapshot  ExpireSnapshots           │
│  UpdateSchema  UpdateSpec  ManageSnapshots                  │
└─────────────────────────┬───────────────────────────────────┘
                          │
┌─────────────────────────▼───────────────────────────────────┐
│                     Storage Layer                            │
│                                                             │
│  SQLite (catalog metadata)   Parquet (data files)           │
│  Avro (manifest files)       JSON (metadata)                │
└─────────────────────────────────────────────────────────────┘
```

**Dependencies:** pyiceberg, pyarrow (Parquet/Arrow), duckdb (SQL queries), SQLite (catalog).

---

## Directory Layout

```
├── libs/                # Core library
│   ├── __init__.py
│   ├── catalog.py       # IcebergCatalog
│   ├── table.py         # IcebergTable
│   ├── schema_manager.py
│   ├── partition_manager.py
│   ├── snapshot_manager.py
│   ├── maintenance.py
│   └── utils.py         # DataGenerator, DisplayHelper
├── helpers/
│   └── query.py         # DuckDB QueryEngine
├── logs/                # Audit trail (iceberg.log)
├── logger_config.py
├── main.py              # Guided chapter demo
├── sql_shell.py         # Interactive SQL REPL
├── requirements.txt
├── README.md
├── demo.py              # (original reference)
├── time_travel.py       # (original reference)
```

---

## Quick Start

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Mode 1 — Guided Demo

```bash
python main.py
```

Walks through 8 chapters with explanations and pauses. Press Enter to advance through each section.

| Chapter | Topic | What happens |
|---------|-------|-------------|
| 1 | Setup & Basics | Create namespace, define schema, create table |
| 2 | Write Data | Append, append again, overwrite — snapshots created |
| 3 | Read & Query | Full scan, DuckDB queries, aggregations |
| 4 | Schema Evolution | Add column, rename column, drop column |
| 5 | Partition Evolution | Add partition, rename, remove |
| 6 | Time Travel | History, read old snapshot, rollback, restore |
| 7 | Advanced | Tags, branches, table properties, rename table |
| 8 | Maintenance | Expire snapshots, inspect warehouse files |

### Mode 2 — SQL Shell

```bash
python sql_shell.py
```

Interactive REPL. Type SQL-like commands, see results immediately.

```
iceberg> SHOW DATABASES
iceberg> CREATE DATABASE teaching
iceberg> CREATE TABLE teaching.sensors (device_id long, name string, temp double)
iceberg> INSERT INTO teaching.sensors VALUES (1, 'sensor_a', 22.5)
iceberg> SELECT * FROM teaching.sensors
iceberg> SHOW HISTORY teaching.sensors
iceberg> EXIT
```

---

## Supported Commands (SQL Shell)

### Namespace management
```
CREATE DATABASE ns
SHOW DATABASES
DROP DATABASE ns
```

### Table management
```
CREATE TABLE ns.table (col1 TYPE, col2 TYPE, ...)  [PARTITIONED BY (col)]
SHOW TABLES [IN ns]
DESCRIBE [TABLE] ns.table
DROP TABLE ns.table
ALTER TABLE ns.table RENAME TO new_name
SHOW PROPERTIES ns.table
SET TBLPROPERTIES ns.table (key=value, ...)
```

### Data operations
```
INSERT INTO ns.table VALUES (val1, val2, ...)
SELECT * FROM ns.table
SELECT COUNT(*) FROM ns.table
SELECT col1, col2 FROM ns.table
```

### Schema evolution
```
ALTER TABLE ns.table ADD COLUMN col TYPE [OPTIONAL]
ALTER TABLE ns.table RENAME COLUMN old TO new
ALTER TABLE ns.table DROP COLUMN col
```

### Partition evolution
```
ALTER TABLE ns.table ADD PARTITION col [TRANSFORM identity] [AS name]
ALTER TABLE ns.table DROP PARTITION name
```

### Snapshots & time travel
```
SHOW HISTORY [FOR] ns.table
SHOW SNAPSHOTS [FOR] ns.table
TIME TRAVEL TO ns.table SNAPSHOT id
ROLLBACK TO ns.table SNAPSHOT id
TAG ns.table SNAPSHOT id AS name
BRANCH ns.table SNAPSHOT id AS name
```

### Maintenance
```
EXPIRE SNAPSHOTS OF ns.table OLDER THAN days
```

### Supported types
`long`, `int` / `integer`, `string`, `double`, `float`, `boolean`, `timestamp`

---

## Use Case

This project is for **teaching** Apache Iceberg concepts in a classroom setting:

- **Instructor** runs `main.py` in front of the class, pausing at each section to explain
- **Students** use `sql_shell.py` to experiment on their own
- **Logs** in `logs/iceberg.log` provide an audit trail of every operation
- **Warehouse** at `teaching_warehouse/` shows the real file layout (metadata JSON, manifest AVRO, data Parquet)

---

## Requirements

- Python 3.10+
- pyiceberg >=0.8, <1.0
- pyarrow >=14, <20
- duckdb >=1.0, <2.0

---

## License

MIT
