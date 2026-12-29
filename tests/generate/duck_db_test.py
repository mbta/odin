import os
from pathlib import Path
from string import Template
from unittest.mock import patch

import duckdb
import polars as pl
import pyarrow.dataset as pd
import pytest

from odin.generate.data_dictionary import duck_db
from odin.generate.data_dictionary.duck_db import DROP_VIEW
from odin.generate.data_dictionary.duck_db import TableDescription
from odin.generate.data_dictionary.duck_db import ViewBuilder
from odin.generate.data_dictionary.duck_db import comment_view
from odin.generate.data_dictionary.duck_db import create_fares_db
from odin.generate.data_dictionary.duck_db import parse_afc_tableinfos

TABLEINFOS = [
    {
        "v_payment_methods": {
            "type": "static",
            "remarks": "Payment methods",
            "table_infos": [
                {"column_name": "job_id", "data_type": "bigint", "remarks": "bulk insert seq"},
                {
                    "column_name": "paymentmethodmode",
                    "data_type": "varchar",
                    "remarks": "one can't buy product with goodwill",
                },
                {"column_name": "undocumented", "data_type": "varchar", "remarks": None},
                {"column_name": "empty", "data_type": "varchar", "remarks": ""},
            ],
        }
    },
    {"v_no_remarks": {"type": "static", "table_infos": [{"column_name": "a"}]}},
]


def column_comments(con: duckdb.DuckDBPyConnection, schema: str, view: str) -> dict:
    """Return {column_name: comment} for a view."""
    rows = con.execute(
        "SELECT column_name, comment FROM duckdb_columns() "
        "WHERE schema_name = ? AND table_name = ?",
        [schema, view],
    ).fetchall()
    return dict(rows)


def view_comment(con: duckdb.DuckDBPyConnection, schema: str, view: str) -> str | None:
    """Return the table-level comment on a view."""
    row = con.execute(
        "SELECT comment FROM duckdb_views() WHERE schema_name = ? AND view_name = ?",
        [schema, view],
    ).fetchone()
    assert row is not None, f"{schema}.{view} not created"
    return row[0]


def test_parse_afc_tableinfos():
    """Null/empty remarks are dropped; tables without remarks still parse."""
    parsed = parse_afc_tableinfos(TABLEINFOS)

    assert parsed["v_payment_methods"] == TableDescription(
        table="Payment methods",
        columns={
            "job_id": "bulk insert seq",
            "paymentmethodmode": "one can't buy product with goodwill",
        },
    )
    assert parsed["v_no_remarks"] == TableDescription(table=None, columns={})


def test_comment_view():
    """Comments land in duckdb_columns/duckdb_views; quotes are escaped; extras skipped."""
    con = duckdb.connect()
    con.execute("CREATE SCHEMA sb_api;")
    con.execute(
        "CREATE VIEW sb_api.v_payment_methods AS "
        'SELECT 1 AS job_id, 2 AS paymentmethodmode, 3 AS "Odd Name";'
    )
    description = TableDescription(
        table="Payment methods",
        columns={
            "job_id": "bulk insert seq",
            "paymentmethodmode": "one can't buy product with goodwill",
            "Odd Name": 'has "quotes"',
            "not_in_view": "ignored",
        },
    )

    commented = comment_view(
        con,
        "sb_api",
        "v_payment_methods",
        description,
        ["job_id", "paymentmethodmode", "Odd Name"],
    )

    assert commented == 3
    assert view_comment(con, "sb_api", "v_payment_methods") == "Payment methods"
    assert column_comments(con, "sb_api", "v_payment_methods") == {
        "job_id": "bulk insert seq",
        "paymentmethodmode": "one can't buy product with goodwill",
        "Odd Name": 'has "quotes"',
    }


@pytest.fixture
def local_tables(tmp_path: Path) -> Path:
    """Parquet tables laid out like an S3 prefix: <root>/<table>/t.parquet."""
    root = tmp_path / "data"
    for table in ("v_payment_methods", "v_no_remarks"):
        (root / table).mkdir(parents=True)
        pl.DataFrame(
            {"job_id": [1], "paymentmethodmode": ["x"], "undocumented": ["y"]}
        ).write_parquet(root / table / "t.parquet")
    (tmp_path / "empty_sql").mkdir()
    return tmp_path


def test_create_fares_db_comments(local_tables: Path, monkeypatch: pytest.MonkeyPatch):
    """AFC views get comments matched by table name; non-AFC views with same name do not."""
    # create_fares_db creates a credential_chain S3 secret, which fails validation when no AWS
    # credentials are found (e.g. CI). Use fake credentials and ignore any local AWS config.
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_CONFIG_FILE", os.devnull)
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", os.devnull)
    data = local_tables / "data"
    template = Template(
        f"{DROP_VIEW} CREATE VIEW $schema.$table AS "
        f"SELECT $columns FROM read_parquet('{data}/$table/*.parquet');"
    )
    views = [
        ViewBuilder(
            s3_prefix=str(data), schema="sb_api", template=template, describe_from_afc=True
        ),
        ViewBuilder(s3_prefix=str(data), schema="masabi", template=template),
    ]

    with (
        patch.object(duck_db, "dataset_views", views),
        patch.object(duck_db, "list_partitions", lambda p: sorted(os.listdir(p))),
        patch.object(duck_db, "ds_from_path", lambda p: pd.dataset(p.removeprefix("s3://"))),
        patch.object(duck_db, "files", lambda _: local_tables / "empty_sql"),
        patch.object(duck_db, "fetch_afc_descriptions", lambda: parse_afc_tableinfos(TABLEINFOS)),
    ):
        db_path = create_fares_db(str(local_tables))

    with duckdb.connect(db_path, read_only=True) as con:
        assert view_comment(con, "sb_api", "v_payment_methods") == "Payment methods"
        assert column_comments(con, "sb_api", "v_payment_methods") == {
            "job_id": "bulk insert seq",
            "paymentmethodmode": "one can't buy product with goodwill",
            "undocumented": None,
        }
        assert view_comment(con, "sb_api", "v_no_remarks") is None
        assert view_comment(con, "masabi", "v_payment_methods") is None
        assert set(column_comments(con, "masabi", "v_payment_methods").values()) == {None}
