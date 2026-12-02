import os

from odin.utils.aws.s3 import delete_objects
from odin.utils.aws.s3 import list_objects
from odin.utils.locations import AFC_STATUS
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.logger import ProcessLog


def migration() -> None:
    """Clears/refreshes status jsons for v_media and v_person"""
    status_paths = [
        os.path.join(DATA_SPRINGBOARD, AFC_STATUS, f"{table}.json")
        for table in ("v_media", "v_person")
    ]
    log = ProcessLog("odin_migration", migration="alpha_0012")

    # list_objects(status_path) returns the object only if it exists
    objects = [obj.path for path in status_paths for obj in list_objects(path)]
    log.add_metadata(object_count=len(objects))

    delete_failures = delete_objects(objects)
    if delete_failures:
        exception = AssertionError(f"Failed to delete AFC status objects: {delete_failures}")
        log.add_metadata(delete_failures=str(delete_failures))
        log.failed(exception)
        raise exception

    log.complete()
