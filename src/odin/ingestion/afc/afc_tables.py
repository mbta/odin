from odin.utils.instance import get_odin_instance

API_TABLES_ALPHA = [
    "v_accesslevel",
    "v_audits",
    "v_business_entities",
    "v_ca_legal_relations",
    "v_cashboxmovement",
    "v_cashboxmovementmoneydetails",
    "v_cashtype",
    "v_deviceclass",
    "v_entitlements",
    "v_entitlements_full",
    "v_eventgroup",
    "v_eventtext",
    "v_fraud_events",
    "v_fraud_rules",
    "v_groups_roles",
    "v_inspections",
    "v_legal_persons",
    "v_lines",
    "v_media",
    "v_medium_types",
    "v_moneycontainercontentsum",
    "v_moneycontainersum",
    "v_paramgroupitem",
    "v_payment_method_instances",
    "v_payment_methods",
    "v_person",
    "v_product_templates",
    "v_rms",
    "v_rms_ledgers",
    "v_routes",
    "v_salesdetail",
    "v_salestransaction",
    "v_shiftevent",
    "v_stop_points",
    "v_ta_ca_relations",
    "v_ta_legal_relations",
    "v_transit_accounts",
    "v_tsmstatus",
    "v_tvmstation",
    "v_tvmtable",
    "v_user_group_relations",
    "v_users",
    "v_versions",
]

API_TABLES_BETA: list[str] = [
    "v_validation_taps",
    "v_sales_txns",
    "v_products",
    "v_svw_balance_changes",
    "v_eventhistory",
    "v_mainshift",
    "v_trips",
    "v_cashless_payments",
]

API_TABLES_GAMMA: list[str] = []

API_TABLES_DELTA: list[str] = []

API_TABLES_BY_INSTANCE = {
    "alpha": API_TABLES_ALPHA,
    "beta": API_TABLES_BETA,
    "gamma": API_TABLES_GAMMA,
    "delta": API_TABLES_DELTA,
}

# Each AFC table can be archived in the non-restricted schema, the restricted schema, or both.
#
# To minimize the possibility of accidentally exposing restricted data in the
# non-restricted schema, if a table is added to `API_TABLES_RESTRICTED` it is *only*
# available in the restricted schema *unless you explicitly define*
# `API_RESTRICTED_PUBLIC_COLUMNS`, which whitelists columns that should be allowed
# in the non-restricted schema. Whitelisting columns is both necessary and sufficient
# to make data from restricted tables more broadly available
#
# Tables in the restricted schema have status objects with `__restricted` appended
#
# Any tables listed here must also be assigned to an instance in the lists above
# (e.g. `API_TABLES_BETA`)
#
# This applies to the initial configuration of a table. If you add an existing table
# to API_TABLES_RESTRICTED, you will also need to put in a migration to remove it
# from the non-restricted schema in S3, as this does not automatically delete the data
API_TABLES_RESTRICTED: list[str] = [
    "v_media",
    "v_person",
]

# Adding a restricted table here ensures that it also gets a public copy, with ONLY
# these columns included. Must include job_id.
# This applies to the initial configuration of a table. If you remove columns here
# for an existing table, you will also need to put in a migration to remove them
# from the existing data in S3
API_RESTRICTED_PUBLIC_COLUMNS: dict[str, list[str]] = {
    "v_media": [
        "job_id",
        "identity_value",
        "mediumid",
        "idtype",
        "mediumstatus",
        "tat",
        "expirationtimestamp",
        "statuschangetimestamp",
    ],
}

_not_restricted = set(API_RESTRICTED_PUBLIC_COLUMNS) - set(API_TABLES_RESTRICTED)
assert not _not_restricted, (
    f"API_RESTRICTED_PUBLIC_COLUMNS tables missing from API_TABLES_RESTRICTED: "
    f"{sorted(_not_restricted)}"
)
_no_job_id = [t for t, cols in API_RESTRICTED_PUBLIC_COLUMNS.items() if "job_id" not in cols]
assert not _no_job_id, f"API_RESTRICTED_PUBLIC_COLUMNS must include job_id: {_no_job_id}"


def has_restricted_copy(table: str) -> bool:
    """Whether `table` is archived, every column, to the restricted schema."""
    return table in API_TABLES_RESTRICTED


def has_public_copy(table: str) -> bool:
    """
    Whether `table` is archived to the public schema.

    True for every unrestricted table. A restricted table only has a public copy when
    API_RESTRICTED_PUBLIC_COLUMNS lists the columns it may publish.
    """
    return table not in API_TABLES_RESTRICTED or table in API_RESTRICTED_PUBLIC_COLUMNS


def afc_status_key(table: str, restricted: bool) -> str:
    """
    Name of the status object for one copy of `table`, unique across copies.

    Only used for status objects; the dataset folder (and so the DuckDB view) keeps the
    bare table name under the public or restricted schema.
    """
    return f"{table}__restricted" if restricted else table


API_TABLES = API_TABLES_ALPHA + API_TABLES_BETA + API_TABLES_GAMMA + API_TABLES_DELTA

_ODIN_INSTANCE = get_odin_instance()
API_TABLES_INSTANCE = API_TABLES_BY_INSTANCE[_ODIN_INSTANCE]

# Status objects this instance is expected to publish, one per archived copy
API_STATUS_KEYS_INSTANCE: list[str] = []
for _table in API_TABLES_INSTANCE:
    if has_restricted_copy(_table):
        API_STATUS_KEYS_INSTANCE.append(afc_status_key(_table, restricted=True))
    if has_public_copy(_table):
        API_STATUS_KEYS_INSTANCE.append(afc_status_key(_table, restricted=False))
