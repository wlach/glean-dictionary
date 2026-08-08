import hashlib
import json
import logging
import os
import tempfile
from pathlib import Path

import duckdb


DATABASE_FILENAME = "glean_dictionary.duckdb"

logger = logging.getLogger(__name__)

RESOURCE_TABLES = (
    ("applications", "application"),
    ("app_ids", "app_id"),
    ("pings", "ping"),
    ("ping_tables", "ping_table"),
    ("metrics", "metric"),
    ("legacy_metrics", "legacy_metric"),
)

DERIVED_TABLES = (
    "app_summaries",
    "metric_variants",
    "metric_variant_ping_data",
    "bigquery_schema_fields",
)

ALL_TABLES = tuple(table_name for table_name, _ in RESOURCE_TABLES) + DERIVED_TABLES
RESOURCE_TABLE_BY_TYPE = {
    resource_type: table_name for table_name, resource_type in RESOURCE_TABLES
}

EMPTY_TABLE_COLUMNS = {
    "ping_tables": {
        "resource_path": "VARCHAR",
        "app_name": "VARCHAR",
        "app_id": "VARCHAR",
        "name": "VARCHAR",
        "schema_id": "BIGINT",
    },
    "metric_variants": {
        "app_name": "VARCHAR",
        "metric_name": "VARCHAR",
        "variant_id": "BIGINT",
        "id": "VARCHAR",
    },
    "metric_variant_ping_data": {
        "variant_id": "BIGINT",
        "ping_name": "VARCHAR",
    },
    "bigquery_schema_fields": {
        "schema_id": "BIGINT",
        "field_path": "VARCHAR",
    },
}


def _resource_details(path, data):
    parts = path.parts
    name = data.get("name") if isinstance(data, dict) else None

    if path == Path("apps.json"):
        return "app_list", None, None, None
    if len(parts) == 2 and parts[1] == "index.json":
        return "application", parts[0], None, parts[0]
    if len(parts) == 3 and parts[1] == "app_ids":
        app_id = data.get("app_id")
        return "app_id", parts[0], app_id, app_id
    if len(parts) == 3 and parts[1] == "pings":
        return "ping", parts[0], None, name
    if len(parts) == 4 and parts[1] == "tables":
        return "ping_table", parts[0], parts[2], name
    if len(parts) == 3 and parts[1] == "metrics":
        resource_type = "legacy_metric" if parts[0] == "firefox_legacy" else "metric"
        return resource_type, parts[0], None, name
    return "document", None, None, name


def _quote_identifier(value):
    return '"' + value.replace('"', '""') + '"'


class _ColumnType:
    """Incrementally infer the same small set of types used by the catalog."""

    def __init__(self):
        self.kinds = set()
        self.items = None

    def add(self, value):
        if value is None:
            return
        if isinstance(value, bool):
            self.kinds.add("BOOLEAN")
        elif isinstance(value, int):
            self.kinds.add("BIGINT")
        elif isinstance(value, float):
            self.kinds.add("DOUBLE")
        elif isinstance(value, str):
            self.kinds.add("VARCHAR")
        elif isinstance(value, list):
            self.kinds.add("LIST")
            if self.items is None:
                self.items = _ColumnType()
            for item in value:
                self.items.add(item)
        else:
            self.kinds.add("JSON")

    def sql_type(self):
        if self.kinds == {"BOOLEAN"}:
            return "BOOLEAN"
        if self.kinds == {"BIGINT"}:
            return "BIGINT"
        if self.kinds and self.kinds <= {"BIGINT", "DOUBLE"}:
            return "DOUBLE"
        if self.kinds == {"VARCHAR"}:
            return "VARCHAR"
        if self.kinds == {"LIST"} and self.items is not None:
            item_type = self.items.sql_type()
            if item_type in ("BOOLEAN", "BIGINT", "DOUBLE", "VARCHAR"):
                return f"{item_type}[]"
        return "JSON"


class _RowSpool:
    """Spool rows to disk while collecting their table schemas."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.files = {}
        self.columns = {table_name: {} for table_name in ALL_TABLES}
        self.counts = {table_name: 0 for table_name in ALL_TABLES}

    def add(self, table_name, row):
        if table_name not in self.files:
            path = self.directory / f"{table_name}.jsonl"
            self.files[table_name] = path.open("w")
        self.files[table_name].write(json.dumps(row, separators=(",", ":")) + "\n")
        self.counts[table_name] += 1
        for name, value in row.items():
            column = self.columns[table_name].setdefault(name, _ColumnType())
            column.add(value)

    def close(self):
        for file in self.files.values():
            file.close()

    def path(self, table_name):
        return self.directory / f"{table_name}.jsonl"


def _extract_metric_variants(metric, app_name, first_variant_id):
    metric_name = metric.get("name")
    for position, variant in enumerate(metric.pop("variants", [])):
        variant_id = first_variant_id + position
        variant = dict(variant)
        etl = variant.pop("etl", {})
        ping_data = etl.pop("ping_data", {})
        variant_row = {
            "app_name": app_name,
            "metric_name": metric_name,
            "variant_id": variant_id,
            "position": position,
            **variant,
            **etl,
        }
        ping_rows = [
            {
                "variant_id": variant_id,
                "ping_name": ping_name,
                **ping,
            }
            for ping_name, ping in ping_data.items()
        ]
        yield variant_row, ping_rows


def _extract_ping_table_fields(ping_table, schema_ids):
    schema = ping_table.pop("bq_schema", [])
    schema_json = json.dumps(schema, sort_keys=True, separators=(",", ":"))
    schema_key = hashlib.sha256(schema_json.encode()).digest()
    if schema_key in schema_ids:
        ping_table["schema_id"] = schema_ids[schema_key]
        return ()

    schema_id = len(schema_ids)
    schema_ids[schema_key] = schema_id
    ping_table["schema_id"] = schema_id

    def fields_in(fields, parent_path=None):
        for position, field in enumerate(fields):
            field = dict(field)
            children = field.pop("fields", [])
            field_path = f"{parent_path}.{field['name']}" if parent_path else field["name"]
            yield {
                "schema_id": schema_id,
                "field_path": field_path,
                "parent_path": parent_path,
                "position": position,
                **field,
            }
            yield from fields_in(children, field_path)

    return fields_in(schema)


def _spool_rows(output_path, spool):
    variant_id = 0
    schema_ids = {}
    for json_path in sorted(output_path.rglob("*.json")):
        relative_path = json_path.relative_to(output_path)
        document = json.loads(json_path.read_text())
        resource_type, app_name, _, _ = _resource_details(relative_path, document)

        if resource_type == "app_list":
            for position, summary in enumerate(document):
                spool.add("app_summaries", {"position": position, **summary})

        table_name = RESOURCE_TABLE_BY_TYPE.get(resource_type)
        if table_name is None:
            continue

        row = dict(document)
        if resource_type == "metric":
            for variant_row, ping_rows in _extract_metric_variants(row, app_name, variant_id):
                spool.add("metric_variants", variant_row)
                variant_id += 1
                for ping_row in ping_rows:
                    spool.add("metric_variant_ping_data", ping_row)
        elif resource_type == "ping_table":
            for field_row in _extract_ping_table_fields(row, schema_ids):
                spool.add("bigquery_schema_fields", field_row)

        row.setdefault("app_name", app_name)
        spool.add(table_name, {"resource_path": relative_path.as_posix(), **row})


def _write_views(connection):
    connection.execute(
        """
        CREATE VIEW metric_variant_pings AS
        SELECT
            variants.app_name,
            variants.metric_name,
            variants.id AS app_id,
            ping_data.* EXCLUDE (variant_id)
        FROM metric_variant_ping_data AS ping_data
        JOIN metric_variants AS variants USING (variant_id)
        """
    )
    connection.execute(
        """
        CREATE VIEW ping_table_fields AS
        SELECT
            ping_tables.app_name,
            ping_tables.app_id,
            ping_tables.name AS ping_name,
            fields.* EXCLUDE (schema_id)
        FROM ping_tables
        JOIN bigquery_schema_fields AS fields USING (schema_id)
        """
    )


def _write_resource_table(connection, table_name, spool):
    columns = spool.columns[table_name]
    if not columns:
        columns = EMPTY_TABLE_COLUMNS.get(
            table_name, {"resource_path": "VARCHAR", "app_name": "VARCHAR"}
        )
        definitions = ", ".join(
            f"{_quote_identifier(name)} {column_type}" for name, column_type in columns.items()
        )
        connection.execute(f"CREATE TABLE {table_name} ({definitions})")
        return

    column_types = {column_name: column.sql_type() for column_name, column in columns.items()}
    column_definitions = ", ".join(
        f"{_quote_identifier(name)} {column_types[name]}"
        + (" USING COMPRESSION zstd" if column_types[name] == "JSON" else "")
        for name in columns
    )
    connection.execute(f"CREATE TABLE {table_name} ({column_definitions})")
    path = str(spool.path(table_name)).replace("'", "''")
    connection.execute(f"COPY {table_name} FROM '{path}' (FORMAT JSON)")


def write_duckdb_metadata(output_dir):
    """Write a structured DuckDB counterpart to the emitted JSON metadata."""
    output_path = Path(output_dir)
    database_path = output_path / DATABASE_FILENAME
    temporary_path = database_path.with_suffix(".duckdb.tmp")

    for stale_path in (temporary_path, Path(str(temporary_path) + ".wal")):
        if stale_path.exists():
            stale_path.unlink()

    connection = duckdb.connect(
        str(temporary_path),
        config={
            "storage_compatibility_version": "v1.4.0",
            # These are small tables, and parallel JSON readers retain a
            # substantial buffer per thread.
            "threads": "1",
        },
    )
    try:
        with tempfile.TemporaryDirectory(prefix="glean-dictionary-duckdb-") as spool_dir:
            spool = _RowSpool(spool_dir)
            try:
                logger.info("Preparing rows for %s", database_path)
                _spool_rows(output_path, spool)
            finally:
                spool.close()

            for table_name in ALL_TABLES:
                logger.info(
                    "Writing DuckDB table %s (%d rows)",
                    table_name,
                    spool.counts[table_name],
                )
                _write_resource_table(connection, table_name, spool)
        _write_views(connection)
        connection.execute("CHECKPOINT")
    finally:
        connection.close()

    os.replace(temporary_path, database_path)
    return database_path
