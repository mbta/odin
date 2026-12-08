import os
import tempfile

import pyarrow.compute as pc
import pyarrow.parquet as pq

from odin.utils.aws.ecs import AWS_ENV
from odin.utils.aws.s3 import delete_objects
from odin.utils.aws.s3 import download_object
from odin.utils.aws.s3 import list_objects
from odin.utils.aws.s3 import s3_folder
from odin.utils.aws.s3 import upload_file
from odin.utils.locations import AFC_DATA
from odin.utils.locations import AFC_RESTRICTED
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.logger import ProcessLog
from odin.utils.parquet import ds_from_path
from odin.utils.parquet import ds_metadata_min_max

# First v_media job_id to keep, matching API_TABLE_START_JOBID
START_JOB_ID = 19897408


def trim_file(path: str) -> None:
    """Rewrite one S3 parquet file in place, keeping only rows from START_JOB_ID onward."""
    with tempfile.TemporaryDirectory() as tmpdir:
        old_path = os.path.join(tmpdir, "old.parquet")
        new_path = os.path.join(tmpdir, "new.parquet")
        if not download_object(path, old_path):
            raise IOError(f"Failed to download {path}")

        old = pq.ParquetFile(old_path)
        with pq.ParquetWriter(
            new_path, old.schema_arrow, compression="zstd", compression_level=3
        ) as writer:
            for i in range(old.num_row_groups):
                keep = old.read_row_group(i).filter(pc.field("job_id") >= START_JOB_ID)
                if keep.num_rows > 0:
                    writer.write_table(keep)

        if not upload_file(new_path, path):
            raise IOError(f"Failed to upload {path}")


def migration() -> None:
    """
    Remove v_media rows from before its API_TABLE_START_JOBID, in both copies.

    An outdated ECS task name check meant that API_TABLE_START_JOBID was not applied in prod.

    Safe to re-run: files with nothing to remove are left alone.
    """
    log = ProcessLog("odin_migration", migration="alpha_0014")
    if AWS_ENV.lower() != "prod":
        # API_TABLE_START_JOBID only applies in prod
        log.complete(skipped_env=AWS_ENV)
        return

    try:
        delete_paths: list[str] = []
        trim_paths: list[str] = []
        for data_root in (AFC_DATA, AFC_RESTRICTED):
            folder = s3_folder(os.path.join(DATA_SPRINGBOARD, data_root, "v_media"))
            objects = list_objects(folder, in_filter=".parquet")
            # list_objects returns [] on error; don't let that pass as a successful migration
            if not objects:
                raise FileNotFoundError(f"No parquet files found in {folder}")
            for obj in objects:
                min_id, max_id = ds_metadata_min_max(ds_from_path(obj.path), "job_id")
                if max_id < START_JOB_ID:
                    delete_paths.append(obj.path)
                elif min_id < START_JOB_ID:
                    trim_paths.append(obj.path)

        log.add_metadata(delete_count=len(delete_paths), trim_count=len(trim_paths))
        for path in trim_paths:
            trim_file(path)
        delete_failures = delete_objects(delete_paths)
        if delete_failures:
            raise AssertionError(f"Failed to delete AFC v_media objects: {delete_failures}")
    except Exception as exception:
        log.failed(exception)
        raise

    log.complete()
