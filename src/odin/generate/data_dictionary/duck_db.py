import os
import time
from dataclasses import dataclass
from importlib.resources import files
from string import Template
from typing import Any

import duckdb
import urllib3

from odin.utils.logger import ProcessLog
from odin.utils.aws.s3 import list_partitions
from odin.utils.aws.s3 import upload_file
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.locations import CUBIC_ODS_FACT_DATA
from odin.utils.locations import CUBIC_QLIK_DATA
from odin.utils.locations import CUBIC_ODS_DELTA_DATA
from odin.utils.locations import AFC_DATA
from odin.utils.locations import AFC_RESTRICTED
from odin.utils.locations import CUBIC_ODS_REPORTS
from odin.utils.locations import MATERIALIZED_VIEW_STATUS
from odin.utils.locations import MASABI_DATA
from odin.utils.locations import MASABI_RESTRICTED
from odin.utils.parquet import ds_from_path
from odin.utils.parquet import ds_metadata_min_max
from odin.utils.status import StatusValues
from odin.utils.status import iso_column_maxes
from odin.utils.status import publish_status
from odin.utils.status import timestamp_columns
from odin.utils.status import utc_now


DB_FILE = "fares_data_repository.db"
AFC_ROOT = os.getenv("AFC_ROOT", "")


@dataclass
class TableDescription:
    """Table and column descriptions to attach to a view as DuckDB comments."""

    table: str | None
    columns: dict[str, str]


def parse_afc_tableinfos(payload: list[dict[str, Any]]) -> dict[str, TableDescription]:
    """
    Extract table and column descriptions from an AFC `/tableinfos` response.

    :param payload: list of single-key dicts, {table_name: {"remarks": ..., "table_infos": [...]}}

    :return: descriptions keyed by AFC table name; columns without remarks are omitted.
    """
    descriptions: dict[str, TableDescription] = {}
    for table_dict in payload:
        for table_name, table_info in table_dict.items():
            descriptions[table_name] = TableDescription(
                table=table_info.get("remarks") or None,
                columns={
                    col["column_name"]: col["remarks"]
                    for col in table_info.get("table_infos", [])
                    if col.get("column_name") and col.get("remarks")
                },
            )
    return descriptions


def fetch_afc_descriptions() -> dict[str, TableDescription]:
    """
    Fetch table and column descriptions from the AFC `/tableinfos` endpoint.

    Failures are logged and return an empty dict, so the DB file still builds (without comments).
    """
    log = ProcessLog("fetch_afc_descriptions")
    if not AFC_ROOT:
        log.failed(exception=RuntimeError("AFC_ROOT not set; AFC views will have no comments"))
        return {}

    try:
        pool = urllib3.PoolManager(
            headers={
                "client_id": os.getenv("AFC_API_CLIENT_ID", ""),
                "client_secret": os.getenv("AFC_API_CLIENT_SECRET", ""),
            },
            timeout=urllib3.Timeout(total=60),
            retries=False,
        )
        response = pool.request("GET", f"{AFC_ROOT}/tableinfos")
        if response.status != 200:
            raise RuntimeError(f"/tableinfos returned HTTP {response.status}")
        descriptions = parse_afc_tableinfos(response.json())
    except Exception as exception:
        log.failed(exception=exception)
        return {}

    log.complete(table_count=len(descriptions))
    return descriptions


def sql_string(value: str) -> str:
    """Quote `value` as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def sql_identifier(value: str) -> str:
    """Quote `value` as a SQL identifier."""
    return '"' + value.replace('"', '""') + '"'


def comment_view(
    con: duckdb.DuckDBPyConnection,
    schema: str,
    view: str,
    description: TableDescription,
    view_columns: list[str],
) -> int:
    """
    Attach table and column descriptions to a view as DuckDB comments.

    Comments are readable via `duckdb_views().comment` and `duckdb_columns().comment`.
    Descriptions for columns not in `view_columns` are skipped.

    :return: number of columns commented.
    """
    view_ref = f"{sql_identifier(schema)}.{sql_identifier(view)}"
    if description.table:
        con.execute(f"COMMENT ON VIEW {view_ref} IS {sql_string(description.table)};")

    commented = 0
    for column in view_columns:
        remarks = description.columns.get(column)
        if remarks:
            con.execute(
                f"COMMENT ON COLUMN {view_ref}.{sql_identifier(column)} IS {sql_string(remarks)};"
            )
            commented += 1
    return commented


@dataclass
class ViewBuilder:
    """Fields needed to cretae dataset views from parquet files."""

    s3_prefix: str
    schema: str
    template: Template
    is_delta: bool = False
    superseded_by: str | None = None
    # Attach AFC /tableinfos remarks as table/column comments (S&B tables only).
    describe_from_afc: bool = False


DROP_VIEW = "DROP VIEW IF EXISTS $schema.$table;"
READ_PQ = "read_parquet('$s3_path/**/*.parquet', union_by_name = true)"
READ_D = "delta_scan('$s3_path')"

dataset_views = [
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, AFC_DATA),
        schema="sb_api",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ};"
        ),
        describe_from_afc=True,
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, AFC_RESTRICTED),
        schema="sb_restricted",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ};"
        ),
        describe_from_afc=True,
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, CUBIC_ODS_FACT_DATA),
        schema="cubic_ods",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ};"
        ),
        superseded_by=os.path.join(DATA_SPRINGBOARD, CUBIC_ODS_DELTA_DATA),
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, CUBIC_QLIK_DATA),
        schema="cubic_ods_history",
        template=Template(
            (
                f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ} "
                f"WHERE snapshot=(SELECT max(snapshot) FROM {READ_PQ});"
            )
        ),
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, CUBIC_ODS_DELTA_DATA),
        schema="cubic_ods",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_D};"
        ),
        is_delta=True,
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, MASABI_DATA),
        schema="masabi",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ};"
        ),
    ),
    ViewBuilder(
        s3_prefix=os.path.join(DATA_SPRINGBOARD, MASABI_RESTRICTED),
        schema="masabi_restricted",
        template=Template(
            f"{DROP_VIEW} CREATE VIEW $schema.$table AS SELECT $columns FROM {READ_PQ};"
        ),
    ),
]


def publish_mat_view_status(
    view_name: str,
    parquet_path: str,
    run_duration_secs: float,
    tmpdir: str,
) -> None:
    """Publish status of materialized view to `MATERIALIZED_VIEW_STATUS`/`view_name`.json"""
    log = ProcessLog("mat_view_status", view_name=view_name)
    try:
        ds = ds_from_path(parquet_path)
        status: dict[str, StatusValues] = {
            "view": view_name,
            "last_run": utc_now().isoformat(),
            "row_count": ds.count_rows(),
            "max_column_timestamps": iso_column_maxes(
                {
                    column: ds_metadata_min_max(ds, column)[1]
                    for column in timestamp_columns(ds.schema)
                }
            ),
            "run_duration_seconds": round(run_duration_secs, 2),
        }
        log.complete()
    except Exception as exception:
        log.failed(exception)
        return
    publish_status(MATERIALIZED_VIEW_STATUS, view_name, tmpdir, status)


def create_fares_db(folder: str) -> str:
    """
    Create fares data DUCK DB file.

    :param folder: DB FILE export folder.

    :return: full path of created DB file.
    """
    spill_path = os.path.join(folder, "duckdb_spill")
    os.makedirs(spill_path, exist_ok=True)

    write_path = os.path.join(folder, DB_FILE)
    with duckdb.connect(write_path) as con:
        # Hopefully this works on ECS...
        con.execute(
            "CREATE OR REPLACE SECRET secret (TYPE s3, PROVIDER credential_chain, REFRESH auto);"
        )

        con.execute(f"SET temp_directory = '{spill_path}'")
        con.execute("PRAGMA disable_progress_bar;")
        con.execute("PRAGMA disable_print_progress_bar;")

        afc_descriptions: dict[str, TableDescription] = {}
        if any(view.describe_from_afc for view in dataset_views):
            afc_descriptions = fetch_afc_descriptions()

        for view in dataset_views:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {view.schema};")
            for view_table in list_partitions(view.s3_prefix):
                view_log = ProcessLog(
                    "create_table_views",
                    schema=view.schema,
                    view_table=view_table,
                    s3_prefix=view.s3_prefix,
                )

                if view.superseded_by and list_partitions(
                    os.path.join(view.superseded_by, view_table)
                ):
                    view_log.complete(
                        superseded=True, superseded_by=os.path.join(view.superseded_by, view_table)
                    )
                    continue

                try:
                    s3_path = f"s3://{os.path.join(view.s3_prefix, view_table)}"
                    if view.is_delta:
                        ds_columns = ["*"]
                    else:
                        ds_columns = list(ds_from_path(s3_path + "/").schema.names)
                    view_name = view_table.replace(".", "_").lower()
                    view_query = view.template.substitute(
                        schema=view.schema,
                        table=view_name,
                        s3_path=s3_path,
                        columns=",".join(ds_columns),
                    )
                    con.execute(view_query)

                    description = afc_descriptions.get(view_table)
                    if view.describe_from_afc and description:
                        comment_view(con, view.schema, view_name, description, ds_columns)
                except Exception as exception:
                    view_log.failed(exception=exception)

        con.execute("SET preserve_insertion_order=false")
        con.execute("SET threads='1'")
        con.execute("CREATE SCHEMA IF NOT EXISTS cubic_reports;")
        for view_file in files("odin.generate.data_dictionary.sql.mat_views").iterdir():
            if not view_file.name.endswith(".sql"):
                continue
            view_log = ProcessLog("create_report_mat_views", view_name=view_file.stem)  # type: ignore[attr-defined]
            try:
                view_name = view_file.stem  # type: ignore[attr-defined]
                view_query = view_file.read_text()

                mat_view_path = os.path.join(folder, "table.parquet")
                mat_view_query = f"COPY ({view_query}) TO '{mat_view_path}' (FORMAT parquet);"
                started = time.perf_counter()
                con.execute(mat_view_query)
                upload_path = os.path.join(
                    DATA_SPRINGBOARD, CUBIC_ODS_REPORTS, view_name, "table.parquet"
                )
                upload_file(mat_view_path, upload_path)
                run_duration_secs = time.perf_counter() - started
                view_query = f"CREATE VIEW cubic_reports.{view_name} AS SELECT * FROM read_parquet('s3://{upload_path}')"
                con.execute(view_query)

                publish_mat_view_status(view_name, mat_view_path, run_duration_secs, folder)
                os.remove(mat_view_path)

                view_log.complete()
            except Exception as exception:
                view_log.failed(exception=exception)
        con.execute("SET threads='4'")
        for view_file in files("odin.generate.data_dictionary.sql.views").iterdir():
            if not view_file.name.endswith(".sql"):
                continue
            view_log = ProcessLog(
                "create_report_views",
                view_type="cubic_report",
                view_name=view_file.stem,  # type: ignore[attr-defined]
            )
            try:
                view_query = view_file.read_text()
                con.execute(view_query)
            except Exception as exception:
                view_log.failed(exception=exception)

    return write_path
