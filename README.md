# Iceberg from Scratch

A teaching toolkit for [Apache Iceberg](https://iceberg.apache.org/), built with [PyIceberg](https://py.iceberg.apache.org/), [DuckDB](https://duckdb.org/), and [Polars](https://pola.rs/).

Designed for classroom instruction: run the guided demo to walk through Iceberg concepts chapter by chapter, or use the interactive SQL shell for hands-on exploration.

---

## Features

- **Guided Demo** — Step-by-step walkthrough covering schemas, snapshots, time travel, schema evolution, partitioning, and maintenance.
- **Interactive SQL Shell** — Type SQL commands against Iceberg tables with DuckDB as the query engine.
- **Partition Awareness** — Queries on partitioned tables log which partitions are scanned, demonstrating partition pruning in action.
- **Time Travel** — Read, roll back, and restore any historical snapshot. Tag and branch snapshots for advanced workflows.
- **Full SQL Support** — `SELECT`, `INSERT`, `DELETE`, `UPDATE`, `LIMIT`, aggregations, and more — all powered by DuckDB.
- **Polars-native** — All query results are rendered via Polars, not Pandas, for better performance and a cleaner API.
- **Audit Trail** — Every operation is logged to `logs/iceberg.log` with snapshot IDs, record counts, and metadata locations.
- **Warehouse Introspection** — Inspect the on-disk layout of metadata JSON, manifest Avro, and data Parquet files.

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
│  IcebergCatalog    IcebergTable    SchemaManager             │
│  PartitionManager  SnapshotManager MaintenanceManager        │
│  DataGenerator     DisplayHelper                             │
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

**Dependencies:** PyIceberg, PyArrow, DuckDB, Polars, SQLite.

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

Walks through 8 chapters with explanations. Press Enter to advance.

| Chapter | Topic | What Happens |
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

Interactive REPL. Type SQL commands and see results immediately.

```
iceberg> SHOW DATABASES
iceberg> CREATE DATABASE teaching
iceberg> CREATE TABLE teaching.sensors (device_id long, name string, temp double)
iceberg> INSERT INTO teaching.sensors VALUES (1, 'sensor_a', 22.5)
iceberg> SELECT * FROM teaching.sensors
iceberg> SELECT * FROM teaching.sensors LIMIT 5
iceberg> SHOW HISTORY teaching.sensors
iceberg> EXIT
```

---

## Supported Commands (SQL Shell)

### Namespace Management
| Command | Description |
|---------|-------------|
| `CREATE DATABASE ns` | Create a namespace |
| `SHOW DATABASES` | List all namespaces |
| `DROP DATABASE ns` | Drop a namespace |

### Table Management
| Command | Description |
|---------|-------------|
| `CREATE TABLE ns.table (col TYPE, ...) [PARTITIONED BY (col)]` | Create a table |
| `SHOW TABLES [IN ns]` | List tables |
| `DESCRIBE [TABLE] ns.table` | Show schema |
| `DROP TABLE ns.table` | Drop a table |
| `ALTER TABLE ns.table RENAME TO new_name` | Rename table |
| `SHOW PROPERTIES ns.table` | Show table properties |
| `SET TBLPROPERTIES ns.table (key=value, ...)` | Set table properties |

### Data Operations
| Command | Description |
|---------|-------------|
| `INSERT INTO ns.table VALUES (val1, val2, ...)` | Insert rows |
| `SELECT *|COUNT(*) FROM ns.table [LIMIT n]` | Query data |
| `DELETE FROM ns.table WHERE condition` | Delete rows |
| `UPDATE ns.table SET col=val WHERE condition` | Update rows |

### Schema Evolution
| Command | Description |
|---------|-------------|
| `ALTER TABLE ns.table ADD COLUMN col TYPE [OPTIONAL]` | Add a column |
| `ALTER TABLE ns.table RENAME COLUMN old TO new` | Rename a column |
| `ALTER TABLE ns.table DROP COLUMN col` | Drop a column |

### Partition Evolution
| Command | Description |
|---------|-------------|
| `ALTER TABLE ns.table ADD PARTITION col [TRANSFORM t] [AS name]` | Add partition field |
| `ALTER TABLE ns.table DROP PARTITION name` | Remove partition field |

### Snapshots & Time Travel
| Command | Description |
|---------|-------------|
| `SHOW HISTORY [FOR] ns.table` | Show snapshot history |
| `SHOW SNAPSHOTS [FOR] ns.table` | Show all snapshots |
| `TIME TRAVEL TO ns.table SNAPSHOT id` | Read historical snapshot |
| `ROLLBACK TO ns.table SNAPSHOT id` | Roll back to a snapshot |
| `TAG ns.table SNAPSHOT id AS name` | Tag a snapshot |
| `BRANCH ns.table SNAPSHOT id AS name` | Branch a snapshot |

### Maintenance
| Command | Description |
|---------|-------------|
| `EXPIRE SNAPSHOTS OF ns.table OLDER THAN days` | Expire old snapshots |

### Supported Types
`long`, `int` / `integer`, `string`, `double`, `float`, `boolean`, `timestamp`

---

## Partition Awareness

When you query a partitioned table via the SQL shell, you'll see log messages like:

```
INFO  | Scanning table 'teaching.sensors' | partition: region_partition=USA via DuckDB
INFO  | Ingesting Iceberg data from '/path/to/warehouse/teaching/sensors' into DuckDB query engine ...
```

This demonstrates **partition pruning**: Iceberg only reads the manifest files and data files relevant to the partition, while DuckDB handles the actual SQL execution.

---

## Project Layout

```
├── libs/                    # Core library
│   ├── catalog.py           # IcebergCatalog — namespace & table management
│   ├── table.py             # IcebergTable — read/write, schema, snapshots
│   ├── schema_manager.py    # Schema evolution operations
│   ├── partition_manager.py # Partition evolution operations
│   ├── snapshot_manager.py  # Time travel, rollback, tags, branches
│   ├── maintenance.py       # Expire snapshots, table properties
│   └── utils.py             # DataGenerator, DisplayHelper
├── helpers/
│   └── query.py             # DuckDB QueryEngine with Polars output
├── logs/                    # Audit trail (iceberg.log)
├── logger_config.py         # Logging configuration
├── main.py                  # Guided chapter demo
├── sql_shell.py             # Interactive SQL REPL
├── requirements.txt
└── README.md
```

---

## Use Case

This project is designed for **teaching** Apache Iceberg concepts in a classroom or workshop setting:

- **Instructor** runs `main.py` in front of the class, pausing at each chapter to explain the concepts.
- **Students** use `sql_shell.py` to experiment on their own, running SQL queries, evolving schemas, and time-travelling through snapshots.
- **Logs** in `logs/iceberg.log` provide an audit trail of every operation.
- **Warehouse** at `teaching_warehouse/` reveals the physical file layout — metadata JSON, manifest Avro, data Parquet — making abstract concepts tangible.

---

## Requirements

- Python 3.10+
- PyIceberg >=0.8, <1.0
- PyArrow >=14, <20
- DuckDB >=1.0, <2.0
- Polars >=1.0, <2.0

---

## License

MIT
