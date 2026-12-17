import os
import gzip
import json
import sched
import shutil
import urllib3
import time
from collections import ChainMap
from operator import itemgetter
from pathlib import Path
from typing import Literal, TypedDict, Generator, SupportsInt


from odin.job import OdinJob
from odin.job import job_proc_schedule
from odin.utils.runtime import sigterm_check
from odin.utils.runtime import disk_free_pct
from odin.utils.logger import MdValues
from odin.utils.logger import ProcessLog
from odin.utils.status import iso_as_datetime
from odin.utils.status import iso_column_maxes
from odin.utils.status import progress_fields
from odin.utils.status import publish_status
from odin.utils.status import read_status
from odin.utils.status import StatusValues
from odin.utils.status import utc_now
from odin.utils.locations import AFC_DATA
from odin.utils.locations import AFC_RESTRICTED
from odin.utils.locations import AFC_STATUS
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.aws.ecs import AWS_ENV
from odin.utils.aws.s3 import list_objects, s3_folder
from odin.utils.aws.s3 import download_object
from odin.utils.aws.s3 import upload_file
from odin.utils.aws.s3 import delete_objects
from odin.utils.aws.s3 import S3Object
from odin.ingestion.afc.afc_tables import API_TABLES_INSTANCE
from odin.ingestion.afc.afc_tables import API_RESTRICTED_PUBLIC_COLUMNS
from odin.ingestion.afc.afc_tables import afc_status_key
from odin.ingestion.afc.afc_tables import has_public_copy
from odin.ingestion.afc.afc_tables import has_restricted_copy
from odin.ingestion.afc.afc_tables import _ODIN_INSTANCE
from odin.utils.parquet import ds_metadata_min_max
from odin.utils.parquet import ds_from_path
from odin.utils.parquet import pq_dataset_writer
from odin.utils.parquet import ds_unique_values

import polars as pl


class APIEmptyResponseError(Exception):
    """API Returned 204."""

    pass


NEXT_RUN_DEFAULT = 60 * 60 * 6  # 6 hours
NEXT_RUN_BETA = 60 * 15  # 15 minutes

API_ROOT = os.getenv("AFC_ROOT", "")

# First job_id to load (inclusive)
API_TABLE_START_JOBID = {}
if AWS_ENV.lower() == "prod":
    API_TABLE_START_JOBID.update(
        {
            "v_salesdetail": 10607795,
            "v_salestransaction": 10607905,
            "v_media": 19897408,
        }
    )

REQUEST_RETRIES = 3
REQUEST_RETRY_DELAY_SECS = 10

# Page size requested from the /count endpoint. Also caps how much backlog the status
# file can see in one call: a table more than this many jobs behind reports a floor.
API_COUNT_LIMIT = 10_000

APICounts = list[dict[Literal["jobId", "dataCount"], int]]

APITableSchema = list[dict[Literal["column_name", "data_type"], str]]


class APITableInfo(TypedDict):
    """Schema of dictionary returned from API /tableinfos endpoint for single table."""

    type: Literal["static", "transactional"]
    frequency: str
    remarks: str
    table_infos: APITableSchema


class AFCParquetSnapshot(TypedDict):
    """Lightweight S3 parquet snapshot used for inline health checks."""

    object_count: int
    total_size_bytes: int
    total_rows: int
    min_job_id: int | None
    max_job_id: int | None


def make_pl_schema(schema: APITableInfo) -> pl.Schema:
    """
    Create polars schema from APITableInfo dict.

    :param schema: dictionary of table information from API /tableinfos endpoint.

    :return: schema_list -> polars schema
    """
    converter = {
        "bigint": pl.Int64(),
        "integer": pl.Int32(),
    }
    r_schema = {}
    for col in schema["table_infos"]:
        r_schema[col["column_name"]] = converter.get(col["data_type"], pl.String())

    return pl.Schema(r_schema)


def verify_downloads(path: str, schema: pl.Schema, download_jobs: APICounts) -> None:
    """
    Run checks on downloaded files to ensure they are in alignment with `count` endpoint.

    These checks are based on previous API Endpoints issues that we should confirm have not been
    reintroduced to the API.
     - confirm that `count` and `stagetable` endpoints are in alignment
     - confirm that `stagetable` and tableinfos` (schema) endpoints are in alignment

    :param path: path to downloaded json file
    :param schema: schema of file
    :param download_jobs: job list from `count` endpoint
    """
    log = ProcessLog("verify_downloads", path=path)
    schema_columns = set(schema.names())
    with open(path, "r") as r:
        file_columns = set(json.loads(r.readline()).keys())

    not_in_schema = file_columns - schema_columns
    assert len(not_in_schema) == 0, (
        f"Columns in API download not found in API schema: ({', '.join(not_in_schema)})"
    )

    not_in_file = schema_columns - file_columns
    assert len(not_in_file) == 0, (
        f"Columns in API schema not found in API download: ({', '.join(not_in_file)})"
    )

    # create comparison dataframe with following columns:
    #   jobId -> job_id values to compare
    #   jsonCount -> record count found in json file
    #   dataCount -> record cound from `count` endpoint
    compare_df = (
        pl.scan_ndjson(
            source=path,
            schema=schema,
        )
        .group_by("job_id")
        .len(name="jsonCount")
        .rename({"job_id": "jobId"})
        .join(pl.LazyFrame(download_jobs), on="jobId", coalesce=True, how="full")
        .sort("jobId")
        .collect()
    )

    missing_api = compare_df.filter(pl.col("dataCount").is_null())
    missing_api_str = missing_api.get_column("jobId").str.join(",")[0]
    assert missing_api.height == 0, (
        f"job_id(s) from `stagetable` not in `count` endpoint:({missing_api_str})"
    )

    missing_json = compare_df.filter(pl.col("jsonCount").is_null())
    missing_json_str = missing_json.get_column("jobId").str.join(", ")[0]
    assert missing_json.height == 0, (
        f"job_id(s) from `count` not in `stagetable` endpoint:({missing_json_str})"
    )

    count_diff = compare_df.filter(
        pl.col("jsonCount").is_not_null(),
        pl.col("dataCount").is_not_null(),
        pl.col("jsonCount") != pl.col("dataCount"),
    )
    count_diff_str = count_diff.select(
        pl.format("job_id {}: {}!={}", "jobId", "dataCount", "jsonCount").str.join(", ")
    ).item(0, 0)
    assert count_diff.height == 0, (
        f"record counts from `count` and `stagetable` not equal:({count_diff_str})"
    )
    log.complete()


class ArchiveAFCAPI(OdinJob):
    """Combine AFC API files into single parquet file."""

    def __init__(self, table: str, restricted: bool = False) -> None:
        """
        Create Job instance for one copy of `table`.

        :param table: AFC API table name
        :param restricted: True for the whole-table copy in the restricted schema, False for
            the public copy. The table must have that copy (has_restricted_copy or
            has_public_copy).
        """
        if restricted and not has_restricted_copy(table):
            raise ValueError(f"{table!r} has no restricted copy")
        if not restricted and not has_public_copy(table):
            raise ValueError(f"{table!r} has no public copy")
        self.table = table
        self.restricted = restricted
        self.start_kwargs = {"table": table, "restricted": restricted}
        data_root = AFC_RESTRICTED if restricted else AFC_DATA
        self.export_folder = os.path.join(DATA_SPRINGBOARD, data_root, table)
        self.status_key = afc_status_key(table, restricted)
        # Set by setup_job for the public copy of a restricted table: the only columns
        # synced. None means every column.
        self.public_columns: list[str] | None = None
        # Backlog recorded by re_run_check, published by _write_status. The defaults
        # are the caught-up answer: re_run_check only queries /count when this run
        # downloaded something, and downloading nothing means nothing was available.
        self.jobs_lag = 0
        self.rows_lag = 0
        self.api_latest_job_id: int | None = None
        self.lag_truncated = False
        self.post_snapshot: AFCParquetSnapshot | None = None
        self.pq_job_id = 0
        # S&B's self-reported update frequency, from /tableinfos
        self.table_frequency: str | None = None
        # int if _log_inline_health_metrics ran, else None
        self.regression_count: int | None = None
        # Set by run(); the denominator for the status file's rates.
        self._run_started: float | None = None
        self.headers = {
            "client_id": os.getenv("AFC_API_CLIENT_ID", ""),
            "client_secret": os.getenv("AFC_API_CLIENT_SECRET", ""),
        }

    def make_request(
        self,
        url: str,
        method: str = "GET",
        fields: dict[str, str] | None = None,
        preload_content: bool = True,
    ) -> urllib3.BaseHTTPResponse:
        """
        Make AFC API Request.

        Will raise if 200 status is not returned.

        :param url: full url to be used in Request.
        :param method: (Optional) HTTP request method (such as GET, POST, PUT, etc.)
        :param fields: (Optional) Data to encode and send in request body.
        :param preload_content: (Optional) If True (default) response body preloaded into memory.
                                If False used, call `release_conn()` when done with response

        :return: API Response
        """
        r = self.req_pool.request(method, url=url, fields=fields, preload_content=preload_content)
        if r.status == 204:
            raise APIEmptyResponseError("API 204 Response, NO DATA.")
        elif r.status != 200:
            raise urllib3.exceptions.HTTPError(
                f"API ERROR: {url=} status={r.status} response_data={r.data.decode()}"
            )
        return r

    def _to_int_or_none(
        self,
        value: SupportsInt | str | bytes | bytearray | None,
    ) -> int | None:
        """Best effort conversion to int for metric values."""
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError, OverflowError):
            return None

    def _s3_parquet_snapshot(self, s3_objects: list[S3Object] | None = None) -> AFCParquetSnapshot:
        """Collect near-zero-cost S3 parquet metrics for table health checks."""
        snapshot: AFCParquetSnapshot = {
            "object_count": 0,
            "total_size_bytes": 0,
            "total_rows": 0,
            "min_job_id": None,
            "max_job_id": None,
        }

        s3_objects = s3_objects or list_objects(s3_folder(self.export_folder), in_filter=".parquet")
        if len(s3_objects) == 0:
            return snapshot

        snapshot["object_count"] = len(s3_objects)
        snapshot["total_size_bytes"] = sum(obj.size_bytes for obj in s3_objects)

        try:
            ds = ds_from_path(s3_folder(self.export_folder))
            snapshot["total_rows"] = int(ds.count_rows())
            min_job_id, max_job_id = ds_metadata_min_max(ds, "job_id")
            snapshot["min_job_id"] = self._to_int_or_none(min_job_id)
            snapshot["max_job_id"] = self._to_int_or_none(max_job_id)
        except Exception as exc:
            ProcessLog(
                "afc_api_metrics_snapshot_failed",
                table=self.table,
                export_folder=self.export_folder,
            ).failed(exc)

        return snapshot

    def _log_inline_health_metrics(
        self,
        pre_snapshot: AFCParquetSnapshot,
        post_snapshot: AFCParquetSnapshot,
    ) -> None:
        """Log pre/post parquet health metrics and emit regression errors."""
        health_log = ProcessLog("afc_api_inline_health_metrics", table=self.table)
        health_log.add_metadata(
            table_type=self.table_type,
            pre_object_count=pre_snapshot["object_count"],
            post_object_count=post_snapshot["object_count"],
            pre_total_rows=pre_snapshot["total_rows"],
            post_total_rows=post_snapshot["total_rows"],
            pre_total_size_bytes=pre_snapshot["total_size_bytes"],
            post_total_size_bytes=post_snapshot["total_size_bytes"],
            pre_min_job_id=pre_snapshot["min_job_id"],
            post_min_job_id=post_snapshot["min_job_id"],
            pre_max_job_id=pre_snapshot["max_job_id"],
            post_max_job_id=post_snapshot["max_job_id"],
        )

        # Regressions are only meaningful for transactional tables
        regressions = []
        if self.table_type == "transactional":
            if (
                pre_snapshot["max_job_id"] is not None
                and post_snapshot["max_job_id"] is not None
                and post_snapshot["max_job_id"] < pre_snapshot["max_job_id"]
            ):
                regressions.append(
                    (
                        "parquet_max_job_id decreased after write: "
                        f"{post_snapshot['max_job_id']} < {pre_snapshot['max_job_id']}"
                    )
                )

            if (
                pre_snapshot["min_job_id"] is not None
                and post_snapshot["min_job_id"] is not None
                and post_snapshot["min_job_id"] > pre_snapshot["min_job_id"]
            ):
                regressions.append(
                    (
                        "parquet_min_job_id increased after write: "
                        f"{post_snapshot['min_job_id']} > {pre_snapshot['min_job_id']}"
                    )
                )

            if post_snapshot["total_rows"] < pre_snapshot["total_rows"]:
                regressions.append(
                    (
                        "parquet total row count decreased after write: "
                        f"{post_snapshot['total_rows']} < {pre_snapshot['total_rows']}"
                    )
                )

            if post_snapshot["total_size_bytes"] < pre_snapshot["total_size_bytes"] * 0.75:
                regressions.append(
                    (
                        "parquet total bytes decreased after write: "
                        f"{post_snapshot['total_size_bytes']} < {pre_snapshot['total_size_bytes']}"
                    )
                )

            if post_snapshot["object_count"] < pre_snapshot["object_count"]:
                regressions.append(
                    (
                        "parquet object_count decreased after write: "
                        f"{post_snapshot['object_count']} < {pre_snapshot['object_count']}"
                    )
                )

        self.regression_count = len(regressions)
        for issue in regressions:
            ProcessLog(
                "afc_api_inline_health_regression",
                table=self.table,
                table_type=self.table_type,
            ).failed(RuntimeError(issue))

        health_log.complete(
            regression_count=len(regressions),
            health_status="regression" if regressions else "ok",
        )

    def setup_job(self) -> None:
        """
        Gather data required to run ArchiveAFCAPI.

        1. Pull Table schema and type from `tableinfos` endpoint.
        2. Capture largest job_id already processed from parquet dataset.
        3. Pull list of available job_id's from `count` endpoint.
            `count` endpoint should always return some amount of job_id's, even when called
            with only "table_name" parameter.
        """
        log = ProcessLog("setup_job", table=self.table, restricted=self.restricted)
        # set self.schema
        tableinfos_url = f"{API_ROOT}/tableinfos"

        r = None
        last_exc: Exception = None  # type: ignore
        for _ in range(REQUEST_RETRIES):
            try:
                r = self.make_request(tableinfos_url)
                break
            except Exception as exc:
                last_exc = exc
                time.sleep(REQUEST_RETRY_DELAY_SECS)
        if r is None:
            log.failed(exception=last_exc)
            raise last_exc

        schemas_list: list[dict[str, APITableInfo]] = r.json()
        schemas_dict: dict[str, APITableInfo] = dict(ChainMap(*schemas_list))
        self.schema = make_pl_schema(schemas_dict[self.table])
        schema_cols = set(self.schema.names())

        # Which columns this copy syncs:
        #   restricted copy                    every column
        #   public copy of a restricted table  only the API_RESTRICTED_PUBLIC_COLUMNS allowlist
        #   public copy of any other table     every column
        if not self.restricted and has_restricted_copy(self.table):
            allowlist = API_RESTRICTED_PUBLIC_COLUMNS[self.table]
            # API column order, so new files match those already in the public copy
            self.public_columns = [col for col in self.schema.names() if col in allowlist]
            # Withheld columns include any added upstream since the allowlist was written;
            # logged so new columns can be reviewed for publishing.
            log.add_metadata(
                withheld_columns=",".join(sorted(schema_cols - set(allowlist))),
                missing_public_columns=",".join(sorted(set(allowlist) - schema_cols)),
            )

        # columns to be converted to datetime types
        # default polars datetime parser can not understand S&B timestamp string format
        self.ts_cols = [
            ti["column_name"]
            for ti in schemas_dict[self.table]["table_infos"]
            if "timestamp" in ti["data_type"]
        ]

        if self.public_columns is not None:
            self.ts_cols = [col for col in self.ts_cols if col in self.public_columns]

        # set self.table_type
        # this determines of process performs incremental load or full refresh
        self.table_type = schemas_dict[self.table]["type"]

        # reported in the JSON status file
        self.table_frequency = schemas_dict[self.table].get("frequency")

        # set self.pq_job_id from parquet dataset or specified start point
        last_exported_id = 0
        if list_objects(s3_folder(self.export_folder), in_filter=".parquet"):
            _, last_exported_id = ds_metadata_min_max(
                ds_from_path(f"s3://{self.export_folder}"), "job_id"
            )
        # pq_job_id is the last job_id already loaded, so start one before the first wanted
        self.pq_job_id = max(last_exported_id, API_TABLE_START_JOBID.get(self.table, 1) - 1)
        self.max_job_id = 0

        log.complete(pq_job_id=self.pq_job_id)

    def api_job_ids(self, job_id_from: int) -> Generator[APICounts]:
        """
        Generate job_id's from /count endpoint.

        Will pull job_ids from /count endpoint in batches until no more job_ids are available.

        :param job_id_from: job_id to start pulling from (exclusive)

        :return: sorted list of APICounts
        """
        count_url = f"{API_ROOT}/count"
        req_fields = {"table_name": self.table, "limit": str(API_COUNT_LIMIT)}
        while True:
            req_fields["jobIdFrom"] = str(job_id_from)
            try:
                r = self.make_request(count_url, fields=req_fields)
            except APIEmptyResponseError:
                break
            api_counts: APICounts = r.json()
            # /count endpoint currently returns results inclusive if `jobIdFrom` parameter
            # however this is not documented so this process is designed to work with the endpoint
            # being either inclusive or exclusive of the `jobIdFrom` parameter
            api_counts = sorted(
                [j for j in api_counts if j["jobId"] > job_id_from], key=itemgetter("jobId")
            )
            if len(api_counts) > 0:
                yield api_counts
            else:
                break
            job_id_from = api_counts[-1]["jobId"]

    def download_json(self, download_jobs: APICounts) -> None:
        """
        Download and verify a gzipped AFC table batch, retrying failed attempts.

        Args:
            download_jobs: Jobs to download, sorted by ascending job ID.

        Raises:
            AssertionError: The download does not match the API count or schema.
            OSError: All download, decompression, or parse attempts failed.
        """
        job_id_from = download_jobs[0]["jobId"]
        job_id_to = download_jobs[-1]["jobId"]
        num_rows = sum(j["dataCount"] for j in download_jobs)
        log = ProcessLog(
            "afc_api_download_json",
            table=self.table,
            job_id_from=job_id_from,
            job_id_to=job_id_to,
            num_rows=num_rows,
        )

        url = f"{API_ROOT}/stagetable"
        fields = {
            "table_name": self.table,
            "responseType": "application/json",
            "compression": "gzip",
            "jobIdFrom": str(job_id_from),
            "jobIdTo": str(job_id_to),
        }

        json_path = os.path.join(self.tmpdir, f"{job_id_from}.json")
        gz_path = f"{json_path}.gz"
        last_exc: Exception | None = None
        for retry_num in range(REQUEST_RETRIES):
            try:
                r = self.make_request(url, fields=fields, preload_content=False)
                try:
                    with open(gz_path, mode="wb") as gz_write:
                        shutil.copyfileobj(r, gz_write)
                except Exception:
                    r.close()
                    raise
                r.release_conn()

                with gzip.open(gz_path, mode="rb") as gz_read, open(json_path, mode="wb") as json_w:
                    shutil.copyfileobj(gz_read, json_w)

                verify_downloads(json_path, self.schema, download_jobs)
                os.remove(gz_path)
                log.complete()
                return
            except AssertionError as exc:
                Path(gz_path).unlink(missing_ok=True)
                Path(json_path).unlink(missing_ok=True)
                log.failed(exc)
                raise
            except Exception as exc:
                last_exc = exc
                ProcessLog(
                    "download_json",
                    gz_path=gz_path,
                    json_path=json_path,
                    retrying=retry_num,
                    exception=str(exc),
                )
                Path(gz_path).unlink(missing_ok=True)
                Path(json_path).unlink(missing_ok=True)
                if retry_num < REQUEST_RETRIES - 1:
                    time.sleep(REQUEST_RETRY_DELAY_SECS)

        log.add_metadata(print_log=False, last_exception=str(last_exc))
        try:
            raise IOError("Failed to download and convert JSON file.") from last_exc
        except OSError as error:
            log.failed(error)
            raise

    def load_job_ids(self) -> None:
        """
        Load API data based on job_id values.

        JobId pagination will be done with data returned from `count` endpoint.

        API data will be downloaded in batches to limit API reponse time.
        """
        log = ProcessLog("load_job_ids", table=self.table, pq_job_id=self.pq_job_id)
        # assume 12 bytes per column to ballbark 50mb per request
        min_disk_free_pct = 60
        target_rows = int(50 * 1024 * 1024 / (12 * self.schema.len()))
        download_jobs: APICounts = []
        download_rows = 0
        api_max_job_id = 0
        stopped_early = False
        for job_ids in self.api_job_ids(self.pq_job_id):
            api_max_job_id = max(api_max_job_id, job_ids[-1]["jobId"])
            for api_job in job_ids:
                # extra check to make certain jobId should be processed
                if int(api_job["jobId"]) <= int(self.pq_job_id):
                    continue
                download_jobs.append(api_job)
                download_rows += int(api_job["dataCount"])
                self.max_job_id = int(api_job["jobId"])
                if download_rows > target_rows:
                    self.download_json(download_jobs)
                    download_jobs = []
                    download_rows = 0
                # stop if disk is getting too full
                if disk_free_pct() < min_disk_free_pct:
                    stopped_early = True
                    break
            if len(download_jobs) > 0:
                self.download_json(download_jobs)

            # This is ugly, but should work for now...
            if disk_free_pct() < min_disk_free_pct:
                stopped_early = True
                break
        log.complete(
            api_max_job_id=api_max_job_id,
            max_job_id=self.max_job_id,
            stopped_early=stopped_early,
        )

    def sync_parquet(self) -> None:
        """Convert json to parquet and sync with S3 files."""
        log = ProcessLog("afc_api_sync_parquet")
        sync_paths = []
        for json_file in sorted(Path(self.tmpdir).iterdir(), key=os.path.getmtime):
            if json_file.suffix != ".json":
                continue
            pq_path = str(json_file.absolute()).replace(".json", ".parquet")
            lf = pl.scan_ndjson(
                json_file.absolute(),
                schema=self.schema,
            ).with_columns(pl.col(self.ts_cols).str.head(19).str.to_datetime("%Y-%m-%d %H:%M:%S"))
            if self.public_columns is not None:
                lf = lf.select(self.public_columns)
            lf.sink_parquet(
                pq_path,
                compression="zstd",
                compression_level=3,
                row_group_size=int(1024 * 1024 / (8 * self.schema.len())),
            )
            json_file.unlink()
            pq_row_count = ds_from_path(pq_path).count_rows()
            if pq_row_count > 0:
                sync_paths.append(pq_path)
                log.add_metadata(pq_path=pq_path, pq_row_count=pq_row_count)

        if len(sync_paths) == 0:
            return

        found_objs = list_objects(s3_folder(self.export_folder), in_filter=".parquet")
        pre_snapshot = self._s3_parquet_snapshot(found_objs)
        del_objs = []
        if self.table_type == "transactional":
            # `transactional` table type is supposed to be incremental (append-only) data model
            if found_objs:
                sync_file = found_objs[-1].path.replace("s3://", "")
                s3_pq_file = os.path.join(self.tmpdir, sync_file.replace("/table_", "/temp_"))
                download_object(found_objs[-1].path, s3_pq_file)
                sync_paths.insert(0, s3_pq_file)
        elif self.table_type == "static":
            # `static` table type should only ever be comprised of 1 jobId value and
            # operates as truncate -> reload operation
            del_objs = [obj.path for obj in found_objs]
            assert ds_unique_values(ds_from_path(sync_paths), ["job_id"]).num_rows == 1
        else:
            raise NotImplementedError(f"S&B API table 'type' of ({self.table_type}) not supported.")

        # Create new merged parquet file(s)
        new_paths = pq_dataset_writer(
            source=ds_from_path(sync_paths),
            export_folder=os.path.join(self.tmpdir, self.export_folder),
            export_file_prefix="table",
        )

        # Check for sigterm before upload (can't be un-done)
        sigterm_check()
        delete_objects(del_objs)
        for new_path in new_paths:
            move_path = new_path.replace(f"{self.tmpdir}/", "")
            upload_file(new_path, move_path)
        post_snapshot = self._s3_parquet_snapshot()
        self._log_inline_health_metrics(pre_snapshot, post_snapshot)
        # Ground truth for the status file: what actually landed in S3 this run.
        self.post_snapshot = post_snapshot
        log.complete()

    def re_run_check(self) -> int:
        """
        Determine when job should be re-run.

        If `count` returning more than 1 job, based on self.max_job_id, more jobs available.

        Also records the outstanding backlog for the status file; /count returns a dataCount
        per job, giving both the number of jobs and the number of rows still to ingest.
        """
        log = ProcessLog("re_run_check", table=self.table, max_job_id=self.max_job_id)
        return_duration = NEXT_RUN_BETA if _ODIN_INSTANCE == "beta" else NEXT_RUN_DEFAULT
        if self.max_job_id > 0:
            r = self.make_request(
                url=f"{API_ROOT}/count",
                fields={
                    "table_name": self.table,
                    "jobIdFrom": str(self.max_job_id),
                    "limit": str(API_COUNT_LIMIT),
                },
            )
            remaining_jobs: APICounts = r.json()
            remaining_count = len(remaining_jobs)
            if remaining_count > 1:
                return_duration = 60 * 5
            api_latest_job_id = max((j["jobId"] for j in remaining_jobs), default=0)
            # /count is inclusive of jobIdFrom, so the already-ingested job at
            # max_job_id comes back in this list; counting it would overstate the backlog
            pending = [j for j in remaining_jobs if j["jobId"] > self.max_job_id]
            self.jobs_lag = len(pending)
            self.rows_lag = sum(int(j["dataCount"]) for j in pending)
            self.api_latest_job_id = api_latest_job_id
            self.lag_truncated = remaining_count >= API_COUNT_LIMIT
            log.add_metadata(
                remaining_job_count=remaining_count,
                api_latest_job_id=api_latest_job_id,
                jobs_lag=self.jobs_lag,
                rows_lag=self.rows_lag,
            )
        else:
            # Nothing newer than pq_job_id was downloaded, so it is the API's latest jobId.
            # Leaving None would look like a new jobId and reset api_latest_job_first_seen.
            self.api_latest_job_id = self.pq_job_id
        log.complete(return_duration=return_duration)
        return return_duration

    def _max_timestamps(self) -> dict[str, MdValues]:
        """Log the maximum value for each timestamp column, from parquet metadata."""
        if not getattr(self, "ts_cols", []):
            return {}
        log = ProcessLog("afc_max_timestamps", table=self.table)
        maxes: dict[str, MdValues] = {}
        try:
            ds = ds_from_path(s3_folder(self.export_folder))
            # sync_parquet stores ts_cols as Datetime; anything else is unknown
            maxes = iso_column_maxes(
                {column: ds_metadata_min_max(ds, column)[1] for column in self.ts_cols}
            )
            log.complete()
        except Exception as exception:
            log.failed(exception)
        return maxes

    def _write_status(self, next_run_secs: int) -> None:
        """
        Publish this table's ingestion status to S3 as JSON.

        Status is best-effort: publish_status swallows its own failures.

        :param next_run_secs: seconds until this table's next scheduled run
        """
        now = utc_now()
        snapshot = self.post_snapshot or self._s3_parquet_snapshot()
        row_count = snapshot["total_rows"]
        prev = read_status(AFC_STATUS, self.status_key, self.scratch)
        # pending_since measures how long the pipeline has been behind the API
        pending_since = None
        if self.jobs_lag > 0:
            carried = None if prev is None else iso_as_datetime(prev.get("pending_since"))
            pending_since = (carried or now).isoformat()
        # Carries forward while the API's most recent jobId is unchanged, restarts on new jobId
        first_seen = now
        if prev is not None and prev.get("api_latest_job_id") == self.api_latest_job_id:
            first_seen = iso_as_datetime(prev.get("api_latest_job_first_seen")) or now
        status: dict[str, StatusValues] = {
            "table": self.table,
            "restricted": self.restricted,
            "export_folder": self.export_folder,
            "table_type": getattr(self, "table_type", None),
            "table_frequency": self.table_frequency,
            "last_run": now.isoformat(),
            "row_count": row_count,
            "object_count": snapshot["object_count"],
            "total_size_bytes": snapshot["total_size_bytes"],
            "max_job_id": snapshot["max_job_id"],
            "api_latest_job_id": self.api_latest_job_id,
            # Most recent time this job has seen a new jobId in the API
            # If a job carries forwards a time that is older than some
            # threshold (e.g. 24 hours), then S&B has not published
            # new data since that time, which might merit an alert.
            "api_latest_job_first_seen": first_seen.isoformat(),
            "jobs_lag": self.jobs_lag,
            "rows_lag": self.rows_lag,
            "pending_since": pending_since,
            "lag_truncated": self.lag_truncated,
            "regression_count": self.regression_count,
            "max_column_timestamps": self._max_timestamps() if snapshot["object_count"] else {},
            "next_run_seconds": next_run_secs,
        }
        # No watermark/lag_secs: this job has no event time, so only the row-rate half
        # of progress_fields applies.
        progress = progress_fields(
            prev=prev,
            now=now,
            run_duration_secs=(
                None if self._run_started is None else time.perf_counter() - self._run_started
            ),
            row_count=row_count,
            comparable=prev is not None,
        )
        rows_per_second = progress.get("rows_per_second")
        if isinstance(rows_per_second, (int, float)) and rows_per_second > 0:
            progress["catchup_processing_seconds"] = int(self.rows_lag / rows_per_second)
        elif self.rows_lag == 0:
            progress["catchup_processing_seconds"] = 0
        status.update(progress)
        publish_status(AFC_STATUS, self.status_key, self.scratch, status)

    def run(self) -> int:
        """
        Archive S&B AFC Data from API.

        Process:
            1. setup job by:
                - pulling table schema from API Endpoint
                - grab the largest job_id already processed, from parquet files
                - grab job_id's available from /count endpoint
            2. Loop through all available job_id's returned from /count endpoint.
                - Download job_id ranges in batches as json.gz files.
            3. Convert json file(s) to parquet and merge with S3 parquet files.
            4. Determine next_runs_secs duration.

        May 12, 2025 - API has been updated to always return results from "count" endpoint.
        June 2, 2025 - Updated to handle "static" and "transactional" table types.
        """
        self._run_started = time.perf_counter()
        # Current timetout set to 10 mins, for full PROD deployment should be no more than 2 mins.
        self.req_pool = urllib3.PoolManager(
            headers=self.headers,
            timeout=urllib3.Timeout(total=60 * 10),  # 10 minute total timeout
            retries=False,  # No retries, if retry-able failures are documented, can be updated
        )
        self.setup_job()
        self.load_job_ids()
        next_run_duration = self.re_run_check()
        self.sync_parquet()
        self._write_status(next_run_duration)
        return next_run_duration


def schedule_afc_archive(schedule: sched.scheduler) -> None:
    """
    Schedule All Jobs for AFC API Archive process.

    A table with both a restricted and a public copy gets one job per copy.

    :param schedule: application scheduler
    """
    for table in API_TABLES_INSTANCE:
        if has_restricted_copy(table):
            job = ArchiveAFCAPI(table, restricted=True)
            schedule.enter(0, 1, job_proc_schedule, (job, schedule))
        if has_public_copy(table):
            job = ArchiveAFCAPI(table, restricted=False)
            schedule.enter(0, 1, job_proc_schedule, (job, schedule))
