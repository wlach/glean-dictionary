import json
import os
from pathlib import Path

import duckdb


DATABASE_FILENAME = "glean_dictionary.duckdb"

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


def _column_type(values):
    values = [value for value in values if value is not None]
    if not values:
        return "JSON"
    if all(isinstance(value, bool) for value in values):
        return "BOOLEAN"
    if all(isinstance(value, int) and not isinstance(value, bool) for value in values):
        return "BIGINT"
    if all(isinstance(value, (int, float)) and not isinstance(value, bool) for value in values):
        return "DOUBLE"
    if all(isinstance(value, str) for value in values):
        return "VARCHAR"
    if all(isinstance(value, list) for value in values):
        items = [item for value in values for item in value]
        item_type = _column_type(items)
        if item_type in ("BOOLEAN", "BIGINT", "DOUBLE", "VARCHAR"):
            return f"{item_type}[]"
    return "JSON"


def _insert_rows(connection, table_name, placeholders, rows, batch_size=250):
    row_placeholder = f"({placeholders})"
    for offset in range(0, len(rows), batch_size):
        batch = rows[offset : offset + batch_size]
        batch_placeholders = ",".join(row_placeholder for _ in batch)
        parameters = [value for row in batch for value in row]
        connection.execute(
            f"INSERT INTO {table_name} VALUES {batch_placeholders}", parameters
        )


def _extract_metric_variants(metric, app_name, derived_rows):
    metric_name = metric.get("name")
    for position, variant in enumerate(metric.pop("variants", [])):
        variant_id = len(derived_rows["metric_variants"])
        variant = dict(variant)
        etl = variant.pop("etl", {})
        ping_data = etl.pop("ping_data", {})
        derived_rows["metric_variants"].append(
            {
                "app_name": app_name,
                "metric_name": metric_name,
                "variant_id": variant_id,
                "position": position,
                **variant,
                **etl,
            }
        )
        for ping_name, ping in ping_data.items():
            derived_rows["metric_variant_ping_data"].append(
                {
                    "variant_id": variant_id,
                    "ping_name": ping_name,
                    **ping,
                }
            )


def _extract_ping_table_fields(ping_table, derived_rows, schema_ids):
    schema = ping_table.pop("bq_schema", [])
    schema_key = json.dumps(schema, sort_keys=True, separators=(",", ":"))
    if schema_key in schema_ids:
        ping_table["schema_id"] = schema_ids[schema_key]
        return

    schema_id = len(schema_ids)
    schema_ids[schema_key] = schema_id
    ping_table["schema_id"] = schema_id

    def add_fields(fields, parent_path=None):
        for position, field in enumerate(fields):
            field = dict(field)
            children = field.pop("fields", [])
            field_path = (
                f"{parent_path}.{field['name']}" if parent_path else field["name"]
            )
            derived_rows["bigquery_schema_fields"].append(
                {
                    "schema_id": schema_id,
                    "field_path": field_path,
                    "parent_path": parent_path,
                    "position": position,
                    **field,
                }
            )
            add_fields(children, field_path)

    add_fields(schema)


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


def _write_resource_table(connection, table_name, rows):
    if not rows:
        columns = EMPTY_TABLE_COLUMNS.get(
            table_name, {"resource_path": "VARCHAR", "app_name": "VARCHAR"}
        )
        definitions = ", ".join(
            f"{_quote_identifier(name)} {column_type}"
            for name, column_type in columns.items()
        )
        connection.execute(f"CREATE TABLE {table_name} ({definitions})")
        return

    column_names = []
    for row in rows:
        for column_name in row:
            if column_name not in column_names:
                column_names.append(column_name)

    column_types = {
        column_name: _column_type([row.get(column_name) for row in rows])
        for column_name in column_names
    }
    column_definitions = ", ".join(
        f"{_quote_identifier(name)} {column_types[name]}"
        + (" USING COMPRESSION zstd" if column_types[name] == "JSON" else "")
        for name in column_names
    )
    connection.execute(f"CREATE TABLE {table_name} ({column_definitions})")

    placeholders = ", ".join(
        "?::JSON" if column_types[name] == "JSON" else "?" for name in column_names
    )
    values = []
    for row in rows:
        values.append(
            tuple(
                json.dumps(row.get(name), separators=(",", ":"))
                if column_types[name] == "JSON" and row.get(name) is not None
                else row.get(name)
                for name in column_names
            )
        )
    _insert_rows(connection, table_name, placeholders, values)


def write_duckdb_metadata(output_dir):
    """Write a structured DuckDB counterpart to the emitted JSON metadata."""
    output_path = Path(output_dir)
    database_path = output_path / DATABASE_FILENAME
    temporary_path = database_path.with_suffix(".duckdb.tmp")

    for stale_path in (temporary_path, Path(str(temporary_path) + ".wal")):
        if stale_path.exists():
            stale_path.unlink()

    connection = duckdb.connect(
        str(temporary_path), config={"storage_compatibility_version": "v1.4.0"}
    )
    try:
        resource_rows = {resource_type: [] for _, resource_type in RESOURCE_TABLES}
        derived_rows = {table_name: [] for table_name in DERIVED_TABLES}
        schema_ids = {}
        for json_path in sorted(output_path.rglob("*.json")):
            relative_path = json_path.relative_to(output_path)
            document = json.loads(json_path.read_text())
            resource_type, app_name, _, _ = _resource_details(relative_path, document)
            if resource_type == "app_list":
                derived_rows["app_summaries"].extend(
                    {"position": position, **summary}
                    for position, summary in enumerate(document)
                )
            if resource_type in resource_rows:
                row = dict(document)
                if resource_type == "metric":
                    _extract_metric_variants(row, app_name, derived_rows)
                elif resource_type == "ping_table":
                    _extract_ping_table_fields(row, derived_rows, schema_ids)
                row.setdefault("app_name", app_name)
                row = {"resource_path": relative_path.as_posix(), **row}
                resource_rows[resource_type].append(row)
        for table_name, resource_type in RESOURCE_TABLES:
            _write_resource_table(connection, table_name, resource_rows[resource_type])
        for table_name in DERIVED_TABLES:
            _write_resource_table(connection, table_name, derived_rows[table_name])
        _write_views(connection)
        connection.execute("CHECKPOINT")
    finally:
        connection.close()

    os.replace(temporary_path, database_path)
    return database_path
