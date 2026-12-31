import os
import sched

from odin.job import OdinJob
from odin.job import job_proc_schedule
from odin.utils.aws.ecs import AWS_ENV
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.locations import ODIN_DICTIONARY
from odin.utils.aws.s3 import upload_file
from odin.generate.data_dictionary.duck_db import create_fares_db

NEXT_RUN_DEFAULT = 60 * 60 * 24  # 24 hours


class DataDictionary(OdinJob):
    """Generate Data Dictionary for Odin Springboard partition."""

    def run(self) -> int:
        """
        Create and upload DuckDB access file.

        AFC table and column descriptions are attached as DuckDB comments, readable with:

            SELECT schema_name, table_name, column_name, comment FROM duckdb_columns();
            SELECT schema_name, view_name, comment FROM duckdb_views();
        """
        db_file = create_fares_db(self.tmpdir)
        db_obj_name = os.path.basename(db_file)
        if AWS_ENV.lower() != "prod":
            db_obj_name = db_obj_name.replace(".db", f"_{AWS_ENV}.db")
        upload_path = os.path.join(DATA_SPRINGBOARD, ODIN_DICTIONARY, db_obj_name)
        upload_file(db_file, upload_path)

        return NEXT_RUN_DEFAULT


def schedule_dictionary(schedule: sched.scheduler) -> None:
    """
    Schedule DataDictionary process.

    :param schedule: application scheduler
    """
    job = DataDictionary()
    schedule.enter(0, 1, job_proc_schedule, (job, schedule))
