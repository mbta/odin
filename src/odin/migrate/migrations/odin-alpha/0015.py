import os

from odin.utils.aws.ecs import AWS_ENV
from odin.utils.aws.s3 import delete_object
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.locations import ODIN_DICTIONARY
from odin.utils.logger import ProcessLog


def migration() -> None:
    """Delete data dictionary json, which is no longer generated (the .db file is kept)"""
    json_name = "data_dictionary.json"
    if AWS_ENV.lower() != "prod":
        json_name = f"data_dictionary_{AWS_ENV}.json"
    json_path = os.path.join(DATA_SPRINGBOARD, ODIN_DICTIONARY, json_name)
    log = ProcessLog("odin_migration", migration="alpha_0015", json_path=json_path)

    # S3 deletes are idempotent, so this succeeds if the object does not exist
    if delete_object(json_path) is not None:
        exception = AssertionError(f"Failed to delete data dictionary json: {json_path}")
        log.failed(exception)
        raise exception

    log.complete()
