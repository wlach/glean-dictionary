import json

import duckdb
import pytest

from etl.duckdb import DATABASE_FILENAME, _ColumnType, write_duckdb_metadata


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        ([None], "JSON"),
        ([1, 2], "BIGINT"),
        ([1, 2.5], "DOUBLE"),
        ([[], ["one", "two"]], "VARCHAR[]"),
        ([[{"name": "one"}]], "JSON"),
        ([True, 1], "JSON"),
    ],
)
def test_column_type_inference(values, expected):
    column = _ColumnType()
    for value in values:
        column.add(value)
    assert column.sql_type() == expected


def test_write_duckdb_metadata(tmp_path):
    output_dir = tmp_path / "data"
    metrics_dir = output_dir / "fenix" / "metrics"
    tables_dir = output_dir / "fenix" / "tables" / "org_mozilla_fenix"
    legacy_dir = output_dir / "firefox_legacy" / "metrics"
    metrics_dir.mkdir(parents=True)
    tables_dir.mkdir(parents=True)
    legacy_dir.mkdir(parents=True)

    (output_dir / "apps.json").write_text(json.dumps([{"app_name": "fenix"}]))
    (metrics_dir / "data_test_metric.json").write_text(
        json.dumps(
            {
                "name": "test.metric",
                "description": "A metric",
                "tags": ["test"],
                "details": {"kind": "counter"},
                "variants": [
                    {
                        "id": "org.mozilla.fenix",
                        "channel": "release",
                        "description": "release",
                        "etl": {
                            "bigquery_column_name": "metrics.test_metric",
                            "ping_data": {"metrics": {"bigquery_table": "fenix.metrics"}},
                        },
                    }
                ],
            }
        )
    )
    (tables_dir / "metrics.json").write_text(
        json.dumps(
            {
                "name": "metrics",
                "app_id": "org.mozilla.fenix",
                "bq_schema": [
                    {
                        "name": "metrics",
                        "type": "RECORD",
                        "mode": "NULLABLE",
                        "fields": [
                            {
                                "name": "test_metric",
                                "type": "INTEGER",
                                "mode": "NULLABLE",
                            }
                        ],
                    }
                ],
            }
        )
    )
    (legacy_dir / "data_legacy_metric.json").write_text(
        json.dumps({"name": "legacy_metric", "description": "A legacy metric"})
    )

    database_path = write_duckdb_metadata(output_dir)

    assert database_path == output_dir / DATABASE_FILENAME
    with duckdb.connect(str(database_path), read_only=True) as connection:
        assert connection.execute("SELECT name FROM metrics").fetchone() == ("test.metric",)
        assert connection.execute("SELECT name FROM legacy_metrics").fetchone() == (
            "legacy_metric",
        )
        metric = connection.execute(
            "SELECT description, tags[1], details->>'kind', resource_path "
            "FROM metrics WHERE app_name = 'fenix'"
        ).fetchone()
        assert metric == (
            "A metric",
            "test",
            "counter",
            "fenix/metrics/data_test_metric.json",
        )
        assert "data" not in {
            row[1] for row in connection.execute("PRAGMA table_info('metrics')").fetchall()
        }
        assert "variants" not in {
            row[1] for row in connection.execute("PRAGMA table_info('metrics')").fetchall()
        }
        assert connection.execute(
            "SELECT metric_name, position, id, bigquery_column_name FROM metric_variants"
        ).fetchone() == (
            "test.metric",
            0,
            "org.mozilla.fenix",
            "metrics.test_metric",
        )
        assert connection.execute(
            "SELECT ping_name, bigquery_table FROM metric_variant_pings"
        ).fetchone() == ("metrics", "fenix.metrics")
        assert connection.execute(
            "SELECT variant_id, ping_name FROM metric_variant_ping_data"
        ).fetchone() == (0, "metrics")
        assert connection.execute(
            "SELECT field_path, parent_path, type FROM ping_table_fields ORDER BY field_path"
        ).fetchall() == [
            ("metrics", None, "RECORD"),
            ("metrics.test_metric", "metrics", "INTEGER"),
        ]
        assert connection.execute("SELECT count(*) FROM bigquery_schema_fields").fetchone() == (2,)
        assert connection.execute("SELECT position, app_name FROM app_summaries").fetchone() == (
            0,
            "fenix",
        )


def test_write_empty_duckdb_metadata(tmp_path):
    database_path = write_duckdb_metadata(tmp_path)

    with duckdb.connect(str(database_path), read_only=True) as connection:
        assert connection.execute("SELECT count(*) FROM metric_variant_pings").fetchone() == (0,)
        assert connection.execute("SELECT count(*) FROM ping_table_fields").fetchone() == (0,)
