import logging
import os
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
)

logger = logging.getLogger(__name__)


class DataGenerator:
    """Generate sample PyArrow tables from an Iceberg schema."""
    COUNTRIES = ["USA", "Canada", "UK", "Germany", "France", "Australia", "India", "China", "Japan", "Brazil"]
    STATUSES = ["OK", "ERROR", "WARNING", "CRITICAL", "UNKNOWN"]
    DEVICES = [f"SENSOR_{i:04d}" for i in range(1, 101)]

    @staticmethod
    def sensor_schema() -> Schema:
        return Schema(
            NestedField(field_id=1, name="device_id", field_type=LongType(), required=True),
            NestedField(field_id=2, name="device_name", field_type=StringType(), required=True),
            NestedField(field_id=3, name="status", field_type=StringType(), required=True),
            NestedField(field_id=4, name="temperature", field_type=DoubleType(), required=True),
            NestedField(field_id=5, name="humidity", field_type=FloatType(), required=True),
            NestedField(field_id=6, name="timestamp", field_type=TimestampType(), required=True),
            NestedField(field_id=7, name="location", field_type=StringType(), required=True),
        )

    @staticmethod
    def user_schema() -> Schema:
        return Schema(
            NestedField(field_id=1, name="user_id", field_type=LongType(), required=True),
            NestedField(field_id=2, name="name", field_type=StringType(), required=True),
            NestedField(field_id=3, name="email", field_type=StringType(), required=True),
            NestedField(field_id=4, name="country", field_type=StringType(), required=True),
            NestedField(field_id=5, name="age", field_type=IntegerType(), required=True),
            NestedField(field_id=6, name="is_active", field_type=BooleanType(), required=True),
            NestedField(field_id=7, name="created_at", field_type=TimestampType(), required=True),
        )

    @staticmethod
    def generate_sensor_data(num_rows: int, arrow_schema: pa.Schema) -> pa.Table:
        base = datetime.now()
        columns = {}
        for field in arrow_schema:
            col_name = field.name
            pa_type = str(field.type)
            if pa_type.startswith("int64") or pa_type.startswith("long"):
                columns[col_name] = list(range(1001, 1001 + num_rows))
            elif pa_type.startswith("double") or pa_type.startswith("float64"):
                columns[col_name] = [20.0 + (i * 0.5) for i in range(num_rows)]
            elif pa_type.startswith("float") or pa_type.startswith("float32"):
                columns[col_name] = [float(50 + (i % 40)) for i in range(num_rows)]
            elif pa_type.startswith("bool"):
                columns[col_name] = [i % 2 == 0 for i in range(num_rows)]
            elif pa_type.startswith("timestamp") or pa_type.startswith("date"):
                columns[col_name] = [base for _ in range(num_rows)]
            elif pa_type.startswith("int32") or pa_type.startswith("integer"):
                columns[col_name] = [i for i in range(num_rows)]
            else:
                columns[col_name] = [f"val_{i}" for i in range(num_rows)]
        return pa.Table.from_pydict(columns, schema=arrow_schema)

    @staticmethod
    def generate_user_data(num_rows: int, arrow_schema: pa.Schema) -> pa.Table:
        base = datetime.now()
        columns = {}
        for field in arrow_schema:
            col_name = field.name
            pa_type = str(field.type)
            if pa_type.startswith("int64") or pa_type.startswith("long"):
                columns[col_name] = list(range(1, 1 + num_rows))
            elif pa_type.startswith("double") or pa_type.startswith("float64"):
                columns[col_name] = [20.0 + (i * 0.5) for i in range(num_rows)]
            elif pa_type.startswith("float") or pa_type.startswith("float32"):
                columns[col_name] = [float(50 + (i % 40)) for i in range(num_rows)]
            elif pa_type.startswith("bool"):
                columns[col_name] = [i % 2 == 0 for i in range(num_rows)]
            elif pa_type.startswith("timestamp") or pa_type.startswith("date"):
                columns[col_name] = [base for _ in range(num_rows)]
            elif pa_type.startswith("int32") or pa_type.startswith("integer"):
                columns[col_name] = [i for i in range(num_rows)]
            else:
                columns[col_name] = [f"val_{i}" for i in range(num_rows)]
        return pa.Table.from_pydict(columns, schema=arrow_schema)


class DisplayHelper:
    """Format and print chapter headings, data tables, and warehouse layouts."""
    SEPARATOR = "=" * 90

    @staticmethod
    def chapter(title: str):
        print()
        print(DisplayHelper.SEPARATOR)
        print(f"  {title}")
        print(DisplayHelper.SEPARATOR)

    @staticmethod
    def section(title: str):
        print()
        print(f"  --- {title} ---")

    @staticmethod
    def show(title: str, data):
        print()
        print(f"  [{title}]")
        if data is None:
            print("  (empty)")
        elif hasattr(data, "to_pandas"):
            print(pl.from_arrow(data).to_string(index=False))
        elif hasattr(data, "df"):
            print(pl.from_arrow(data.fetch_arrow_table()).to_string(index=False))
        else:
            print(data)

    @staticmethod
    def inspect_warehouse(path: str):
        print(f"\n  Warehouse contents ({path}):")
        for root, dirs, files in os.walk(path):
            level = root.replace(path, "").count(os.sep)
            indent = "  " * (level + 1)
            sub = "  " * (level + 1)
            print(f"{indent}{os.path.basename(root)}/")
            for f in files[:10]:
                print(f"{sub}{f}")
            if len(files) > 10:
                print(f"{sub}... ({len(files)} files total)")
