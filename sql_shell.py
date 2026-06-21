"""
Iceberg SQL Shell — interactive REPL for teaching Iceberg concepts.

Type SQL-like commands and see results immediately.
Run with:  python sql_shell.py
"""

import logging
import os
import shutil
import re
from datetime import datetime

import polars as pl
import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField,
    LongType,
    StringType,
    TimestampType,
    IntegerType,
    DoubleType,
    BooleanType,
    FloatType,
    IcebergType,
)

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

setup_logging(level=logging.WARNING)
logger = logging.getLogger(__name__)

WAREHOUSE = os.path.abspath("./teaching_warehouse")

_TYPE_MAP = {
    "long": LongType(),
    "int": IntegerType(),
    "integer": IntegerType(),
    "string": StringType(),
    "double": DoubleType(),
    "float": FloatType(),
    "bool": BooleanType(),
    "boolean": BooleanType(),
    "timestamp": TimestampType(),
}


def parse_type(raw: str) -> IcebergType:
    t = _TYPE_MAP.get(raw.lower())
    if t is None:
        raise ValueError(f"Unknown type: {raw}")
    return t


def tokenize(line: str) -> list[str]:
    return re.findall(r"(?:[^\s(),]|\([^)]*\))+|,", line.strip())


def parse_create_table(tokens: list[str]):
    """CREATE TABLE ns.table (col TYPE, ...) [PARTITIONED BY (col)]"""
    if len(tokens) < 4:
        return None, "syntax: CREATE TABLE ns.table (col TYPE, ...)"
    full_name = tokens[2]
    rest = " ".join(tokens[3:])
    m = re.match(r"\((.+?)\)\s*(PARTITIONED\s+BY\s*\((.+?)\)\s*)?$", rest, re.IGNORECASE)
    if not m:
        return None, "syntax: CREATE TABLE ns.table (col TYPE, ...)"
    col_defs = m.group(1)
    part_col = m.group(3)
    fields = []
    for part in col_defs.split(","):
        part = part.strip()
        if not part:
            continue
        bits = part.split()
        if len(bits) < 2:
            return None, f"bad column definition: {part}"
        col_name = bits[0]
        col_type = parse_type(bits[1])
        required = True
        if len(bits) > 2 and bits[2].upper() == "OPTIONAL":
            required = False
        fields.append(NestedField(field_id=len(fields) + 1, name=col_name, field_type=col_type, required=required))
    schema = Schema(*fields)
    part_spec = None
    if part_col:
        from pyiceberg.partitioning import PartitionSpec, PartitionField
        from pyiceberg.transforms import IdentityTransform
        part_col = part_col.strip()
        src_id = None
        for f in fields:
            if f.name == part_col:
                src_id = f.field_id
                break
        if src_id is None:
            return None, f"partition column '{part_col}' not found in schema"
        part_spec = PartitionSpec(PartitionField(name=part_col, transform=IdentityTransform(), source_id=src_id, field_id=1000))
    return ("create_table", full_name, schema, part_spec), None


def parse_insert(tokens: list[str]):
    """INSERT INTO ns.table VALUES (v1, v2, ...)"""
    if "VALUES" not in [t.upper() for t in tokens]:
        return None, "syntax: INSERT INTO ns.table VALUES (v1, v2, ...)"
    vi = None
    for i, t in enumerate(tokens):
        if t.upper() == "VALUES":
            vi = i
            break
    if vi is None or vi < 2:
        return None, "syntax: INSERT INTO ns.table VALUES (v1, v2, ...)"
    full_name = tokens[2]
    val_str = " ".join(tokens[vi + 1:])
    vm = re.findall(r"\(([^)]*)\)", val_str)
    if not vm:
        return None, "syntax: INSERT INTO ns.table VALUES (v1, v2, ...)"
    rows = []
    for vg in vm:
        row = [x.strip().strip("'\"") for x in vg.split(",")]
        rows.append(row)
    return ("insert", full_name, rows), None


def parse_select(tokens: list[str]):
    """SELECT ... FROM ns.table [LIMIT n]"""
    if "FROM" not in [t.upper() for t in tokens]:
        return None, "syntax: SELECT *|COUNT(*) FROM ns.table"
    fi = None
    for i, t in enumerate(tokens):
        if t.upper() == "FROM":
            fi = i
            break
    full_name = tokens[fi + 1] if fi + 1 < len(tokens) else None
    is_count = "COUNT(*)" in " ".join(tokens).upper() or "COUNT(1)" in " ".join(tokens).upper()
    limit = None
    for i, t in enumerate(tokens):
        if t.upper() == "LIMIT" and i + 1 < len(tokens):
            try:
                limit = int(tokens[i + 1])
            except ValueError:
                pass
    cols_part = " ".join(tokens[1:fi]).strip(",") if fi and fi > 1 else "*"
    if cols_part.upper() in ("*", ""):
        cols_part = "*"
    return ("select", full_name, cols_part, is_count, limit), None


def parse_show(tokens: list[str]):
    """SHOW DATABASES|TABLES|HISTORY|SNAPSHOTS|PROPERTIES"""
    what = tokens[1].upper() if len(tokens) > 1 else ""
    rest = " ".join(tokens[2:])

    if what == "DATABASES":
        return ("databases",), None
    elif what == "TABLES":
        ns = None
        m = re.match(r"IN\s+(\w+)", rest, re.IGNORECASE)
        if m:
            ns = m.group(1)
        return ("tables", ns), None
    elif what == "HISTORY":
        fn = rest.replace("FOR ", "", 1).strip() if rest.upper().startswith("FOR") else rest.strip()
        return ("history", fn), None if fn else ("syntax: SHOW HISTORY [FOR] ns.table",)
    elif what == "SNAPSHOTS":
        fn = rest.replace("FOR ", "", 1).strip() if rest.upper().startswith("FOR") else rest.strip()
        return ("snapshots", fn), None if fn else ("syntax: SHOW SNAPSHOTS [FOR] ns.table",)
    elif what == "PROPERTIES":
        return ("properties", rest.strip()), None if rest.strip() else ("syntax: SHOW PROPERTIES ns.table",)
    return None, "syntax: SHOW DATABASES|TABLES|HISTORY|SNAPSHOTS|PROPERTIES"


def parse_describe(tokens: list[str]):
    """DESCRIBE [TABLE] ns.table"""
    idx = 2 if len(tokens) > 2 and tokens[1].upper() == "TABLE" else 1
    if idx >= len(tokens):
        return None, "syntax: DESCRIBE [TABLE] ns.table"
    return ("describe", tokens[idx]), None


def parse_drop(tokens: list[str]):
    """DROP TABLE|DATABASE name"""
    what = tokens[1].upper() if len(tokens) > 1 else ""
    name = tokens[2] if len(tokens) > 2 else ""
    if what == "TABLE":
        return ("drop", "table", name), None if name else ("syntax: DROP TABLE ns.table",)
    elif what == "DATABASE":
        return ("drop", "database", name), None if name else ("syntax: DROP DATABASE ns",)
    return None, "syntax: DROP TABLE|DATABASE name"


def parse_alter_table(tokens: list[str]):
    """ALTER TABLE ns.table OPERATION ..."""
    if len(tokens) < 5:
        return None, "syntax: ALTER TABLE ns.table <operation>"
    full_name = tokens[2]
    op = tokens[3].upper()
    rest = tokens[4:]
    if op == "ADD" and len(rest) >= 2 and rest[0].upper() == "COLUMN":
        col_name = rest[1]
        col_type = parse_type(rest[2]) if len(rest) >= 3 else StringType()
        optional = len(rest) < 4 or rest[3].upper() != "REQUIRED"
        return ("add_column", full_name, col_name, col_type, optional), None
    elif op == "ADD" and len(rest) >= 1 and rest[0].upper() == "PARTITION":
        part_col = rest[1] if len(rest) >= 1 else None
        transform = "identity"
        part_name = None
        for i, r in enumerate(rest):
            if r.upper() == "TRANSFORM" and i + 1 < len(rest):
                transform = rest[i + 1]
            if r.upper() == "AS" and i + 1 < len(rest):
                part_name = rest[i + 1]
        if part_col is None:
            return None, "ADD PARTITION requires a column name"
        return ("add_partition", full_name, part_col, transform, part_name), None
    elif op == "DROP" and len(rest) >= 1:
        if rest[0].upper() == "COLUMN" and len(rest) >= 2:
            return ("drop_column", full_name, rest[1]), None
        if rest[0].upper() == "PARTITION" and len(rest) >= 2:
            return ("drop_partition", full_name, rest[1]), None
        return None, "syntax: ALTER TABLE ns.table DROP COLUMN/PARTITION name"
    elif op == "RENAME":
        if len(rest) >= 1 and rest[0].upper() == "COLUMN" and len(rest) >= 4 and rest[2].upper() == "TO":
            return ("rename_column", full_name, rest[1], rest[3]), None
        if len(rest) >= 1 and rest[0].upper() == "TO" and len(rest) >= 2:
            return ("rename_table", full_name, rest[1]), None
        return None, "syntax: ALTER TABLE ns.table RENAME COLUMN old TO new | RENAME TO new_name"
    return None, "unsupported ALTER operation"


def parse_time_travel(tokens: list[str]):
    """TIME TRAVEL TO ns.table SNAPSHOT id"""
    try:
        si = None
        for i, t in enumerate(tokens):
            if t.upper() == "SNAPSHOT":
                si = i
                break
        if si is None or si < 3:
            return None, "syntax: TIME TRAVEL TO ns.table SNAPSHOT id"
        full_name = tokens[3]
        sid = int(tokens[si + 1])
        return ("time_travel", full_name, sid), None
    except (IndexError, ValueError):
        return None, "syntax: TIME TRAVEL TO ns.table SNAPSHOT id"


def parse_rollback(tokens: list[str]):
    """ROLLBACK TO ns.table SNAPSHOT id"""
    try:
        si = None
        for i, t in enumerate(tokens):
            if t.upper() == "SNAPSHOT":
                si = i
                break
        if si is None or si < 3:
            return None, "syntax: ROLLBACK TO ns.table SNAPSHOT id"
        full_name = tokens[3]
        sid = int(tokens[si + 1])
        return ("rollback", full_name, sid), None
    except (IndexError, ValueError):
        return None, "syntax: ROLLBACK TO ns.table SNAPSHOT id"


def parse_tag(tokens: list[str]):
    """TAG ns.table SNAPSHOT id AS name"""
    try:
        si = ai = None
        for i, t in enumerate(tokens):
            if t.upper() == "SNAPSHOT":
                si = i
            if t.upper() == "AS":
                ai = i
        if si is None or ai is None or si < 1:
            return None, "syntax: TAG ns.table SNAPSHOT id AS name"
        full_name = tokens[1]
        sid = int(tokens[si + 1])
        name = tokens[ai + 1]
        return ("tag", full_name, sid, name), None
    except (IndexError, ValueError):
        return None, "syntax: TAG ns.table SNAPSHOT id AS name"


def parse_branch(tokens: list[str]):
    """BRANCH ns.table SNAPSHOT id AS name"""
    try:
        si = ai = None
        for i, t in enumerate(tokens):
            if t.upper() == "SNAPSHOT":
                si = i
            if t.upper() == "AS":
                ai = i
        if si is None or ai is None or si < 1:
            return None, "syntax: BRANCH ns.table SNAPSHOT id AS name"
        full_name = tokens[1]
        sid = int(tokens[si + 1])
        name = tokens[ai + 1]
        return ("branch", full_name, sid, name), None
    except (IndexError, ValueError):
        return None, "syntax: BRANCH ns.table SNAPSHOT id AS name"


def parse_expire(tokens: list[str]):
    """EXPIRE SNAPSHOTS OF ns.table OLDER THAN days"""
    try:
        of_idx = older_idx = None
        for i, t in enumerate(tokens):
            if t.upper() == "OF":
                of_idx = i
            if t.upper() == "OLDER":
                older_idx = i
        if of_idx is None or older_idx is None:
            return None, "syntax: EXPIRE SNAPSHOTS OF ns.table OLDER THAN days"
        full_name = tokens[of_idx + 1]
        days = int(tokens[older_idx + 2])
        return ("expire", full_name, days), None
    except (IndexError, ValueError):
        return None, "syntax: EXPIRE SNAPSHOTS OF ns.table OLDER THAN days"


def parse_set(tokens: list[str]):
    """SET TBLPROPERTIES ns.table (key=value, ...)"""
    if len(tokens) < 4 or tokens[1].upper() != "TBLPROPERTIES":
        return None, "syntax: SET TBLPROPERTIES ns.table (key=value, ...)"
    full_name = tokens[2]
    rest = " ".join(tokens[3:])
    m = re.search(r"\((.+?)\)", rest)
    if not m:
        return None, "syntax: SET TBLPROPERTIES ns.table (key=value, ...)"
    props = {}
    for pair in m.group(1).split(","):
        pair = pair.strip()
        if "=" in pair:
            k, v = pair.split("=", 1)
            props[k.strip()] = v.strip().strip("'\"")
    return ("set_properties", full_name, props), None


def parse_delete(tokens: list[str]):
    """DELETE FROM ns.table WHERE condition"""
    if len(tokens) < 4 or tokens[1].upper() != "FROM":
        return None, "syntax: DELETE FROM ns.table WHERE condition"
    full_name = tokens[2]
    wi = None
    for i, t in enumerate(tokens):
        if t.upper() == "WHERE":
            wi = i
            break
    condition = " ".join(tokens[wi + 1:]).strip() if wi is not None else ""
    return ("delete", full_name, condition), None


def parse_update(tokens: list[str]):
    """UPDATE ns.table SET col=val [, col2=val2] WHERE condition"""
    if len(tokens) < 5 or tokens[2].upper() != "SET":
        return None, "syntax: UPDATE ns.table SET col=val WHERE condition"
    full_name = tokens[1]
    si = None
    for i, t in enumerate(tokens):
        if t.upper() == "SET":
            si = i
            break
    wi = None
    for i, t in enumerate(tokens):
        if t.upper() == "WHERE":
            wi = i
            break
    assignments_raw = " ".join(tokens[si + 1:wi if wi else None])
    assignments = {}
    for pair in assignments_raw.split(","):
        pair = pair.strip()
        if "=" in pair:
            k, v = pair.split("=", 1)
            assignments[k.strip()] = v.strip().strip("'\"")
    condition = " ".join(tokens[wi + 1:]).strip() if wi is not None else ""
    if wi is None:
        return None, "syntax: UPDATE ns.table SET col=val WHERE condition"
    return ("update", full_name, assignments, condition), None


def parse_command(line: str):
    tokens = tokenize(line)
    if not tokens:
        return None, None
    upper = tokens[0].upper()

    if upper in ("EXIT", "QUIT"):
        return ("exit",), None
    if upper == "HELP":
        return ("help",), None
    if upper == "CREATE" and len(tokens) > 1 and tokens[1].upper() == "DATABASE":
        return ("create_database", " ".join(tokens[2:])), None
    if upper == "CREATE" and len(tokens) > 1 and tokens[1].upper() == "TABLE":
        return parse_create_table(tokens)
    if upper == "INSERT" and tokens[1].upper() == "INTO":
        return parse_insert(tokens)
    if upper == "SELECT":
        return parse_select(tokens)
    if upper == "SHOW":
        return parse_show(tokens)
    if upper in ("DESCRIBE", "DESC"):
        return parse_describe(tokens)
    if upper == "DROP":
        return parse_drop(tokens)
    if upper == "ALTER" and tokens[1].upper() == "TABLE":
        return parse_alter_table(tokens)
    if upper == "TIME" and tokens[1].upper() == "TRAVEL" and tokens[2].upper() == "TO":
        return parse_time_travel(tokens)
    if upper == "ROLLBACK" and tokens[1].upper() == "TO":
        return parse_rollback(tokens)
    if upper == "TAG":
        return parse_tag(tokens)
    if upper == "BRANCH":
        return parse_branch(tokens)
    if upper == "EXPIRE" and tokens[1].upper() == "SNAPSHOTS":
        return parse_expire(tokens)
    if upper == "SET":
        return parse_set(tokens)
    if upper == "DELETE" and tokens[1].upper() == "FROM":
        return parse_delete(tokens)
    if upper == "UPDATE":
        return parse_update(tokens)

    return None, f"unknown command: {line.strip()[:50]}"


def execute(args, catalog):
    qe = QueryEngine()
    try:
        cmd = args[0]

        if cmd == "exit":
            print("Bye.")
            qe.close()
            return False

        if cmd == "help":
            print_help()
            return True

        if cmd == "create_database":
            catalog.create_namespace(args[1])
            print(f"  namespace '{args[1]}' created")

        elif cmd == "create_table":
            _, full_name, schema, part_spec = args
            tbl = catalog.create_table(full_name, schema, partition_spec=part_spec)
            print(f"  table '{full_name}' created")
            print(f"  location: {tbl.location}")

        elif cmd == "insert":
            _, full_name, rows = args
            tbl = catalog.load_table(full_name)
            arrow_schema = tbl.schema().as_arrow()
            columns = {f.name: [] for f in arrow_schema}
            field_types = {f.name: str(f.type) for f in arrow_schema}
            field_order = [f.name for f in arrow_schema]
            for row in rows:
                for i, col in enumerate(field_order):
                    if i < len(row):
                        val = row[i]
                        ft = field_types[col]
                        if ft.startswith("int") or ft.startswith("long"):
                            columns[col].append(int(val))
                        elif ft.startswith("double") or ft.startswith("float"):
                            columns[col].append(float(val))
                        elif ft.startswith("bool"):
                            columns[col].append(val.lower() in ("true", "1", "yes"))
                        elif ft.startswith("timestamp") or ft.startswith("date"):
                            columns[col].append(datetime.now())
                        elif ft.startswith("large_string") or ft.startswith("string") or ft.startswith("utf8"):
                            columns[col].append(val)
                        else:
                            columns[col].append(val)
                    else:
                        columns[col].append(None)
            data = pa.Table.from_pydict(columns, schema=arrow_schema)
            tbl.append(data)
            print(f"  inserted {len(rows)} row(s) into '{full_name}'")

        elif cmd == "select":
            _, full_name, cols_part, is_count, limit = args
            tbl = catalog.load_table(full_name)
            spec = tbl.partition_spec
            if spec and spec.fields:
                schema = tbl.schema()
                for field in spec.fields:
                    src = next((f.name for f in schema.fields if f.field_id == field.source_id), "?")
                    print(f"  [Partition Scan] Scanning partition: {field.name} (source: {src})")
                print(f"  [Partition Scan] Ingesting Iceberg data from '{tbl.location}' into DuckDB query engine ...")
            data = tbl.scan()
            qe.register_table("_t", data)
            limit_clause = f" LIMIT {limit}" if limit is not None else ""
            if is_count:
                qe.show(f"SELECT COUNT(*) AS count FROM _t{limit_clause}")
            elif cols_part == "*":
                qe.show(f"SELECT * FROM _t{limit_clause}")
            else:
                qe.show(f"SELECT {cols_part} FROM _t{limit_clause}")

        elif cmd == "databases":
            nss = catalog.list_namespaces()
            print("  namespaces:")
            for ns in nss:
                name = ns[0] if isinstance(ns, tuple) else ns
                print(f"    {name}")

        elif cmd == "tables":
            ns = args[1]
            if ns:
                tables = catalog.list_tables(ns)
                print(f"  tables in '{ns}':")
                for t in tables:
                    print(f"    {t}")
            else:
                for ns in catalog.list_namespaces():
                    name = ns[0] if isinstance(ns, tuple) else ns
                    for t in catalog.list_tables(name):
                        print(f"    {t}")

        elif cmd == "history":
            tbl = catalog.load_table(args[1])
            SnapshotManager(tbl).list_snapshots()

        elif cmd == "snapshots":
            tbl = catalog.load_table(args[1])
            SnapshotManager(tbl).list_snapshots()

        elif cmd == "properties":
            tbl = catalog.load_table(args[1])
            print(MaintenanceManager(tbl).get_table_properties())

        elif cmd == "describe":
            tbl = catalog.load_table(args[1])
            print(tbl.schema())

        elif cmd == "drop":
            _, kind, name = args
            if kind == "table":
                catalog.drop_table(name)
                print(f"  table '{name}' dropped")
            else:
                catalog.drop_namespace(name)
                print(f"  namespace '{name}' dropped")

        elif cmd == "add_column":
            _, full_name, col_name, col_type, optional = args
            tbl = catalog.load_table(full_name)
            SchemaManager(tbl).add_column(col_name, col_type, required=not optional)
            print(f"  column '{col_name}' added to '{full_name}'")

        elif cmd == "drop_column":
            _, full_name, col_name = args
            tbl = catalog.load_table(full_name)
            SchemaManager(tbl).drop_column(col_name)
            print(f"  column '{col_name}' dropped from '{full_name}'")

        elif cmd == "rename_column":
            _, full_name, old, new = args
            tbl = catalog.load_table(full_name)
            SchemaManager(tbl).rename_column(old, new)
            print(f"  column '{old}' renamed to '{new}' in '{full_name}'")

        elif cmd == "rename_table":
            _, old_name, new_name = args
            catalog.rename_table(old_name, new_name)
            print(f"  table '{old_name}' renamed to '{new_name}'")

        elif cmd == "add_partition":
            _, full_name, col, transform, part_name = args
            tbl = catalog.load_table(full_name)
            PartitionManager(tbl).add_partition(col, transform=transform, partition_name=part_name)
            print(f"  partition added on '{col}' (transform={transform})")

        elif cmd == "drop_partition":
            _, full_name, part_name = args
            tbl = catalog.load_table(full_name)
            PartitionManager(tbl).remove_partition(part_name)
            print(f"  partition '{part_name}' removed")

        elif cmd in ("time_travel", "rollback"):
            _, full_name, sid = args
            tbl = catalog.load_table(full_name)
            sm = SnapshotManager(tbl)
            data = sm.time_travel(sid)
            print(f"  read snapshot {sid} from '{full_name}' ({data.num_rows} rows)")
            qe.register_table("_tt", data)
            qe.show("SELECT * FROM _tt")
            if cmd == "rollback":
                SnapshotManager(catalog.load_table(full_name)).rollback_to_snapshot(sid)
                print(f"  rolled back '{full_name}' to snapshot {sid}")

        elif cmd == "tag":
            _, full_name, sid, tag_name = args
            tbl = catalog.load_table(full_name)
            SnapshotManager(tbl).create_tag(sid, tag_name)
            print(f"  tag '{tag_name}' on snapshot {sid}")

        elif cmd == "branch":
            _, full_name, sid, branch_name = args
            tbl = catalog.load_table(full_name)
            SnapshotManager(tbl).create_branch(sid, branch_name)
            print(f"  branch '{branch_name}' on snapshot {sid}")

        elif cmd == "expire":
            _, full_name, days = args
            tbl = catalog.load_table(full_name)
            MaintenanceManager(tbl).expire_snapshots_by_age(days)
            print(f"  expired snapshots older than {days} days from '{full_name}'")

        elif cmd == "set_properties":
            _, full_name, props = args
            tbl = catalog.load_table(full_name)
            MaintenanceManager(tbl).set_table_properties(props)
            print(f"  properties set on '{full_name}'")

        elif cmd == "delete":
            _, full_name, condition = args
            tbl = catalog.load_table(full_name)
            before = tbl.scan()
            tbl.delete(condition)
            after = tbl.scan()
            print(f"  deleted {before.num_rows - after.num_rows} row(s) from '{full_name}'")

        elif cmd == "update":
            _, full_name, assignments, condition = args
            tbl = catalog.load_table(full_name)
            arrow_data = tbl.scan()
            pl_data = pl.from_arrow(arrow_data)
            if condition:
                matched_idx = set(
                    pl_data.with_row_index("_idx").filter(
                        pl.sql_expr(condition)
                    )["_idx"].to_list()
                )
            else:
                matched_idx = set(range(pl_data.height))
            for col, val in assignments.items():
                if col not in pl_data.columns:
                    continue
                parsed = val
                col_dtype = pl_data.schema[col]
                if col_dtype in (pl.Int64, pl.Int32, pl.Int16, pl.Int8):
                    parsed = int(val)
                elif col_dtype in (pl.Float64, pl.Float32):
                    parsed = float(val)
                elif col_dtype == pl.Boolean:
                    parsed = val.lower() in ("true", "1", "yes")
                mask = pl.Series("_mask", [i in matched_idx for i in range(pl_data.height)])
                pl_data = pl_data.with_columns(
                    pl.when(mask).then(pl.lit(parsed)).otherwise(pl.col(col)).alias(col)
                )
            arrow_data = pl_data.to_arrow()
            target_schema = tbl.schema().as_arrow()
            arrow_data = pa.Table.from_pydict(
                {c.name: arrow_data.column(c.name).to_pylist() for c in target_schema},
                schema=target_schema,
            )
            tbl.overwrite(arrow_data)
            print(f"  updated {len(matched_idx)} row(s) in '{full_name}'")

        else:
            print(f"  unhandled command: {cmd}")

    except Exception as e:
        print(f"  error: {e}")
    finally:
        qe.close()
    return True


def print_help():
    print()
    print("  Commands:")
    print("    CREATE DATABASE ns                  create a namespace")
    print("    CREATE TABLE ns.table (col TYPE, ...)  [PARTITIONED BY (col)]")
    print("    SHOW DATABASES                      list namespaces")
    print("    SHOW TABLES [IN ns]                 list tables")
    print("    DESCRIBE [TABLE] ns.table           show schema")
    print("    INSERT INTO ns.table VALUES (...)   insert rows")
    print("    DELETE FROM ns.table WHERE condition   delete rows")
    print("    UPDATE ns.table SET col=val WHERE condition   update rows")
    print("    SELECT *|COUNT(*) FROM ns.table     query data")
    print("    ALTER TABLE ns.table ADD COLUMN col TYPE [OPTIONAL]")
    print("    ALTER TABLE ns.table RENAME COLUMN old TO new")
    print("    ALTER TABLE ns.table DROP COLUMN col")
    print("    ALTER TABLE ns.table RENAME TO new_name")
    print("    ALTER TABLE ns.table ADD PARTITION col [TRANSFORM t] [AS name]")
    print("    ALTER TABLE ns.table DROP PARTITION name")
    print("    SHOW HISTORY [FOR] ns.table")
    print("    SHOW SNAPSHOTS [FOR] ns.table")
    print("    SHOW PROPERTIES ns.table")
    print("    TIME TRAVEL TO ns.table SNAPSHOT id")
    print("    ROLLBACK TO ns.table SNAPSHOT id")
    print("    TAG ns.table SNAPSHOT id AS name")
    print("    BRANCH ns.table SNAPSHOT id AS name")
    print("    EXPIRE SNAPSHOTS OF ns.table OLDER THAN days")
    print("    SET TBLPROPERTIES ns.table (key=value, ...)")
    print("    DROP TABLE ns.table")
    print("    DROP DATABASE ns")
    print("    HELP")
    print("    EXIT")
    print()
    print("  Types: long, int, string, double, float, boolean, timestamp")
    print()


def main():
    catalog = IcebergCatalog(name="teaching", warehouse_path=WAREHOUSE)

    print()
    print("=" * 60)
    print("  Iceberg SQL Shell")
    print("  Type HELP for commands, EXIT to quit")
    print("=" * 60)
    print()

    while True:
        try:
            line = input("iceberg> ").strip()
            if not line:
                continue
            args, err = parse_command(line)
            if err:
                print(f"  {err}")
                continue
            if args[0] == "exit":
                execute(args, catalog)
                break
            execute(args, catalog)
        except KeyboardInterrupt:
            print("\n  bye.")
            break
        except EOFError:
            print("\n  bye.")
            break


def cleanup():
    if os.path.isdir(WAREHOUSE):
        shutil.rmtree(WAREHOUSE)


if __name__ == "__main__":
    try:
        main()
    finally:
        cleanup()
