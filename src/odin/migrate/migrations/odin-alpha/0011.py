import os

from odin.utils.aws.s3 import delete_objects
from odin.utils.aws.s3 import list_objects
from odin.utils.locations import AFC_RESTRICTED
from odin.utils.locations import AFC_STATUS
from odin.utils.locations import DATA_SPRINGBOARD
from odin.utils.logger import ProcessLog


def migration() -> None:
    """
    Clear old AFC objects left behind by moving v_media and v_person to the restricted schema.

    Deletes:
      - sb/restricted/v_media   (mediumid, engraveid) lookup written by RestrictedAFC; the
                                restricted copy of v_media is now the whole table, reporting
                                status as logs/afc/v_media__restricted.json
      - logs/afc/v_person.json  status of the former public v_person job. v_person is now
                                restricted-only (status: v_person__restricted.json), and the
                                public job never wrote data (table paused upstream), so
                                there is no sb/api/v_person to remove.

    Keeps:
      - sb/api/v_media          public copy (engraveid dropped), continued by
                                ArchiveAFCAPI("v_media", restricted=False)
      - logs/afc/v_media.json   its status object

    Note: an earlier version of this migration, already run on odin-alpha in dev, deleted
    sb/api/v_media, sb/restricted/v_media and logs/afc/v_media.json only. It was changed
    before reaching prod once v_media gained a public copy alongside the restricted one.
    """
    prefix = os.path.join(DATA_SPRINGBOARD, AFC_RESTRICTED, "v_media", "")
    status_path = os.path.join(DATA_SPRINGBOARD, AFC_STATUS, "v_person.json")
    log = ProcessLog("odin_migration", migration="alpha_0011")

    # list_objects(status_path) returns the object only if it exists
    objects = [obj.path for path in [prefix, status_path] for obj in list_objects(path)]
    log.add_metadata(object_count=len(objects))

    delete_failures = delete_objects(objects)
    if delete_failures:
        exception = AssertionError(f"Failed to delete AFC objects: {delete_failures}")
        log.add_metadata(delete_failures=str(delete_failures))
        log.failed(exception)
        raise exception

    log.complete()
