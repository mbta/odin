import os

from odin.utils.aws.s3 import delete_objects
from odin.utils.aws.s3 import list_objects
from odin.utils.locations import AFC_DATA
from odin.utils.locations import AFC_RESTRICTED
from odin.utils.locations import AFC_STATUS
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.logger import ProcessLog


def migration() -> None:
    """
    Clear old AFC v_media files so ArchiveAFCAPI can rebuild it.

    Deletes:
      - sb/api/v_media         public copy; no longer needed
      - sb/restricted/v_media  incomplete version of v_media to be replaced
      - logs/afc/v_media.json  old status file
    """
    prefixes = [
        os.path.join(DATA_SPRINGBOARD, AFC_DATA, "v_media", ""),
        os.path.join(DATA_SPRINGBOARD, AFC_RESTRICTED, "v_media", ""),
    ]
    status_path = os.path.join(DATA_SPRINGBOARD, AFC_STATUS, "v_media.json")
    log = ProcessLog("odin_migration", migration="alpha_0011")

    # list_objects(status_path) returns the object only if it exists
    objects = [obj.path for path in [*prefixes, status_path] for obj in list_objects(path)]
    log.add_metadata(object_count=len(objects))

    delete_failures = delete_objects(objects)
    if delete_failures:
        exception = AssertionError(f"Failed to delete AFC v_media objects: {delete_failures}")
        log.add_metadata(delete_failures=str(delete_failures))
        log.failed(exception)
        raise exception

    log.complete()
