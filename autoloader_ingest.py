# Databricks notebook source
# MAGIC %md
# MAGIC # ADLS TO BRONZE
# MAGIC ## Imports

# COMMAND ----------

# DBTITLE 1,Importing Packages

'''
    Importing Packages
'''
import json
import os
import re
import sys
from collections import Counter
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.functions import col, explode_outer, struct, to_json
from pyspark.sql.types import ArrayType, MapType, StringType, StructField, StructType

# Databricks Git folders put the notebook's own directory on sys.path; add it
# defensively so `common` resolves however the notebook was launched.
_HERE = os.getcwd()
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

try:
    from common.audit import (
        AUTOLOADER_AUDIT_TABLE_SUFFIX, build_audit_row, build_autoloader_audit_row,
        log_stage, workspace_id, write_audit,
    )
    from common.errors import IngestionError
    from common.metrics import stream_metrics
    from common.naming import assign_column_names
    from common.params import (
        clean_param,
        declare_and_read,
        optional_int,
        positive_int,
        require,
        require_identifiers,
        require_table_names,
        resolve_platform_catalog,
    )
except ModuleNotFoundError as exc:  # pragma: no cover - environment wiring
    raise ModuleNotFoundError(
        "Could not import databricks/src/common. The directory holding this notebook "
        f"must be on sys.path. cwd={os.getcwd()}, sys.path[0]={sys.path[0] if sys.path else None}"
    ) from exc

# COMMAND ----------

# MAGIC %md
# MAGIC ## PARAMETERS

# COMMAND ----------

# DBTITLE 1,Parameters and entity configuration
'''
    Parameters: widgets -> cleaned dict -> entity config lookup
'''

# Every notebook parameter with its default. Adding a parameter is one entry here
# (plus REQUIRED_COMMON or REQUIRED_BY_PATTERN below if the run cannot proceed without it).
PARAM_DEFAULTS = {
    "edp_run_id": "",

    # --- Run context, audit only -------------------------------------------------
    # None of these are required: a manual run leaves them empty and the audit row
    # simply records NULL. Never make one mandatory — a run started by hand from the
    # notebook UI has no orchestrator to supply it.
    #
    # From Airflow:   airflow_dag_id, airflow_run_id, family
    # From a job, as Databricks dynamic values:
    #   task_run_id     {{task.run_id}}
    #   notebook_path   {{task.notebook_path}}
    #   attempt_number  {{task.execution_count}}   (counts retries and repairs)
    "airflow_dag_id": "",
    "airflow_run_id": "",
    "family": "",
    "task_run_id": "",
    "notebook_path": "",
    "attempt_number": "",
    # Key of the bronze config table, not the ADF one. The two id spaces overlap
    # numerically (bronze 1..91, ADF 1..155) and map non-trivially (ADF 155 is
    # bronze 42), so the wrong one never errors — it just writes wrong lineage.
    "bronze_entity_id": "",
    "source_entity_name": "",
    "source_owner": "admin",
    "environment": "",
    "source_file_path": "",
    "landing_file_name": "",
    "landing_file_format": "",
    "file_pattern": "",
    "checkpoint_path": "",
    "schema_location": "",
    "target_catalog": "",
    "target_schema": "",
    "target_table": "",
    "bad_records_path": "",
    "archive_file_path": "",
    "archive_retention_days": "",
    "schema_evolution_mode": "rescue",
    "max_files_per_trigger": "",
    "max_bytes_per_trigger": "",
    "payload_record_path": "",
    "delimiter": "",
    # How arrays are flattened: explode | preserve | variant | smart. Empty keeps the
    # per-format default (smart for json, explode for every other format), so an entity
    # configured before this widget existed behaves exactly as it did.
    "array_mode": "",
    # --- Excel only --------------------------------------------------------------
    # Sheet holding the table. Empty = first sheet.
    "excel_sheet_name": "",
    # 1-based row holding the column names, exactly as Excel shows it in the margin.
    # Reports often carry a title block above the real header.
    "excel_header_row": "1",
    # "true" drops the target table, checkpoint and schema location before reading.
    # Off by default: a reload is a deliberate operation, not something every run does.
    "full_reload": "false",
    # Optional override. Empty -> derived from `environment` (e.g. dev -> dev_platform_ca).
    "platform_catalog": "",

    # --- Ingestion pattern -------------------------------------------------------
    # Which pipeline to run. Empty = AUTOLOADER, so entities configured before this
    # parameter existed keep their current behaviour untouched.
    "ingestion_pattern_type": "",

    # --- DELTA_SHARING only ------------------------------------------------------
    # Shared table to stream, catalog.schema.table. Sent by the orchestrator.
    "source_table": "",
    # First version to read. Only used when the stream has no checkpoint yet, and it
    # must be a version the provider still keeps. Empty = start from a full snapshot.
    "starting_version": "",
    # Change-history window the provider guarantees, for the retention warning.
    "retention_days": "3",
    # Lookback for the change-feed probe. Must stay inside retention_days.
    "cdf_probe_days": "1",
    # "true" carries an additive source schema change across restarts.
    "schema_tracking": "true",
}

# Required whatever the pattern.
REQUIRED_COMMON = [
    "edp_run_id", "bronze_entity_id", "source_owner", "source_entity_name",
    "environment", "checkpoint_path", "target_catalog", "target_schema", "target_table",
]

# ...plus whatever the chosen pattern needs on top of that.
REQUIRED_BY_PATTERN = {
    "AUTOLOADER": [
        "source_file_path", "landing_file_name", "landing_file_format",
        "schema_location", "archive_retention_days", "bad_records_path",
        "archive_file_path", "schema_evolution_mode",
    ],
    "DELTA_SHARING": ["source_table"],
}

# What the orchestrator may send, mapped onto the pipeline that runs. The parameter is
# not in the config table yet, so "" has to keep meaning AUTOLOADER: every entity
# configured before this existed keeps its current behaviour.
PATTERN_ALIASES = {
    "": "AUTOLOADER",
    "API": "AUTOLOADER",
    "AUTOLOADER": "AUTOLOADER",
    "FILE": "AUTOLOADER",
    "DELTA_SHARING": "DELTA_SHARING",
    "DELTA SHARING": "DELTA_SHARING",
    "DELTASHARING": "DELTA_SHARING",
    "CDC": "CDC",
}
IMPLEMENTED_PATTERNS = {"AUTOLOADER", "DELTA_SHARING"}

# Identifiers interpolated into SQL (no parameter markers available for them).
IDENTIFIER_PARAMS = ["platform_catalog", "target_catalog", "target_schema", "target_table"]

# Parameters where a null-sentinel word is a legal value in its own right.
KEEP_SENTINELS = frozenset({"schema_evolution_mode"})

# landing_file_format values that mean "a workbook".
EXCEL_FORMATS = frozenset({"xlsx", "xls", "excel"})


def validate_excel_params(params: dict) -> None:
    """Check the Excel layout parameters against what dataAddress can actually express.

    Measured on the workbook reader: dataAddress is EITHER a sheet name OR a cell range,
    never "Sheet!A1". A range wider than the data invents empty columns (A1:J on a
    6-column file returns 10), and A1:XFD1048576 returns 16384 columns in ~7 minutes.
    So a range needs an exact end column, and it cannot also name a sheet.
    """
    raw = params.get("excel_header_row", "").strip() or "1"
    if not raw.isdigit() or int(raw) < 1:
        raise IngestionError(
            f"excel_header_row={params.get('excel_header_row')!r} must be a positive whole "
            "number: the 1-based row holding the column names, as shown in Excel's margin"
        )

    if int(raw) > 1 and params.get("excel_sheet_name", "").strip():
        raise IngestionError(
            "excel_sheet_name cannot be combined with excel_header_row > 1: dataAddress "
            "is either a sheet name or a cell range, never both"
        )


def read_params() -> dict:
    """Declare every widget, read it, and derive the platform catalog."""
    params = declare_and_read(dbutils, PARAM_DEFAULTS, KEEP_SENTINELS)
    # Environment-driven catalog: no dev_* names baked into the code.
    params["platform_catalog"] = resolve_platform_catalog(params)
    # Serverless blocks the notebook context tags, so the host name is the only route
    # to the workspace id that needs no extra job parameter.
    params["_workspace_id"] = workspace_id(spark)
    params["_stage"] = "read_params"
    return params


def resolve_pattern(params: dict) -> str:
    """Which pipeline this entity runs.

    An unrecognised value fails rather than quietly falling back, so a typo in the
    orchestrator cannot send a shared table down the file-ingestion path.
    """
    raw = params["ingestion_pattern_type"].strip().upper()
    if raw not in PATTERN_ALIASES:
        raise IngestionError(
            f"ingestion_pattern_type={raw!r} is not recognised. "
            f"Known values: {sorted(k for k in PATTERN_ALIASES if k)}"
        )
    pattern = PATTERN_ALIASES[raw]
    if pattern not in IMPLEMENTED_PATTERNS:
        raise IngestionError(
            f"ingestion_pattern_type={raw!r} is recognised but not implemented yet "
            f"(implemented: {sorted(IMPLEMENTED_PATTERNS)})"
        )
    return pattern


def validate_retention_window(params: dict) -> None:
    """The change-feed probe window must stay inside the provider's retention.

    A probe older than the retained history raises, which reads as "no CDF" and would
    silently stop ingestion on a perfectly healthy table.
    """
    for name in ("retention_days", "cdf_probe_days"):
        try:
            if float(params[name]) <= 0:
                raise ValueError
        except ValueError:
            raise IngestionError(f"{name}={params[name]!r} must be a positive number") from None

    if float(params["cdf_probe_days"]) > float(params["retention_days"]):
        raise IngestionError(
            f"cdf_probe_days={params['cdf_probe_days']} is outside "
            f"retention_days={params['retention_days']}: the probe would ask for history "
            "the provider no longer keeps and report a readable feed as missing"
        )


def validate_params(params: dict) -> str:
    """Fail the run on a missing parameter or an unusable identifier.

    Returns the resolved ingestion pattern.
    """
    pattern = resolve_pattern(params)
    require(params, REQUIRED_COMMON + REQUIRED_BY_PATTERN[pattern])
    require_identifiers(params, IDENTIFIER_PARAMS)

    if pattern == "DELTA_SHARING":
        require_table_names(params, ["source_table"])
        validate_retention_window(params)

    if pattern == "AUTOLOADER" and params["landing_file_format"].lower().strip() in EXCEL_FORMATS:
        validate_excel_params(params)

    log_stage(params, "validate_params",
              f"Pattern '{pattern}': all required parameters are present and non-empty")
    return pattern


def load_entity_config(params: dict) -> dict:
    """Read the per-entity config columns that are not passed as parameters.

    Reads the bronze config table by bronze_entity_id. The ADF table
    (ingestion_source_entity_api) is keyed by a different id for a different
    grain — one row per API call or account, against one row per bronze table
    here — so looking these columns up there either misses or returns another
    entity's schema, and has no row at all for a manually configured table.
    """
    config_table = (
        f"{params['platform_catalog']}.config.ingestion_source_entity_api_autoloader"
    )
    row = spark.sql(
        f"SELECT api_payload_schema, account_map, next_page_tag_name FROM {config_table} "
        f"WHERE bronze_entity_id = :eid",
        args={"eid": params["bronze_entity_id"]},
    ).first()

    if row is None:
        raise IngestionError(
            f"Entity {params['bronze_entity_id']} not found in {config_table}"
        )

    return {
        "api_payload_schema": clean_param("api_payload_schema", row["api_payload_schema"]),
        # JSON {account folder: account name}
        "account_map": clean_param("account_map", row["account_map"]),
        # The API's pagination marker, dropped after flattening. Per entity, so it comes
        # from the table rather than a widget: the caller does not know it, the config does.
        "next_page_tag_name": clean_param("next_page_tag_name", row["next_page_tag_name"]),
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## RESET

# COMMAND ----------

# DBTITLE 1,Reset tables and checkpoints
def drop_tables_and_checkpoints(params: dict) -> None:
    """
    Drop the target table and clear the Auto Loader checkpoint and schema location.

    Destructive and not reversible: files already archived by cleanSource are no
    longer in the landing path, so a reload cannot recover them. Only runs when
    the full_reload parameter is "true".
    """
    target_full_name = f"{params['target_catalog']}.{params['target_schema']}.{params['target_table']}"

    # 1. Drop the target table
    spark.sql(f"DROP TABLE IF EXISTS {target_full_name}")

    # 2. Clear checkpoint
    dbutils.fs.rm(params['checkpoint_path'], recurse=True)

    # 3. Clear schema location. Auto Loader only: Delta Sharing tracks schema under
    #    the checkpoint, which step 2 already removed.
    if params['schema_location']:
        dbutils.fs.rm(params['schema_location'], recurse=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## COLUMN SHAPING

# COMMAND ----------

# DBTITLE 1,Flatten and shorten column names
def flatten_dataframe(df, array_mode="explode", passthrough_extra=None):
    """
    Flatten structs and maps, and handle arrays according to array_mode.

    Iterative: each pass rewrites the projection once and repeats until a pass
    changes nothing, so nesting depth is unbounded and there is one plan rewrite
    per level instead of one per level per array.

    Args:
        df: Input DataFrame
        array_mode: How to handle ArrayType columns
            - "explode"   : (default) Cartesian product — each array element becomes a row
            - "preserve"  : Keep arrays as native ArrayType (queryable with array functions)
            - "variant"   : Cast arrays to STRING (JSON) — compatible with VARIANT/parse_json()
            - "smart"     : Hybrid — explode arrays of structs, preserve arrays of primitives.
                            Handles JSON APIs that wrap records in arrays (e.g. {"data": [{...}, ...]}).
                            NOTE: requires correct schema inference. If Auto Loader inferred
                            array<string> from empty-array files, clear the schema location first.
        passthrough_extra: Optional set of additional column names to pass through untouched
                           (e.g. the raw source column whose name is dynamic per entity)
    """
    passthrough = {"_rescued_data"}
    if passthrough_extra:
        passthrough.update(passthrough_extra)

    while True:
        projection = []
        changed = False
        exploded = False  # Spark allows at most one generator per select

        for field in df.schema.fields:
            source = col(f"`{field.name}`")
            dtype = field.dataType

            if field.name in passthrough:
                projection.append(source)

            # SCENARIO A: Structs — always flatten regardless of mode
            elif isinstance(dtype, StructType) and dtype.fields:
                for sub_field in dtype.fields:
                    # Use col().getField() instead of col("`parent`.`child`") to
                    # avoid Spark Connect splitting dots inside backtick-quoted names.
                    # Also sanitize the alias to remove dots from derived column names.
                    safe_alias = f"{field.name}_{sub_field.name}".replace('.', '_')
                    projection.append(source.getField(sub_field.name).alias(safe_alias))
                changed = True

            # SCENARIO C: Maps, and structs with no fields — keep the JSON text
            elif isinstance(dtype, (StructType, MapType)):
                projection.append(source.cast("string").alias(f"{field.name}_raw_json"))
                changed = True

            # SCENARIO B: Arrays — behavior depends on array_mode
            elif isinstance(dtype, ArrayType) and _array_explodes(dtype, array_mode):
                if exploded:
                    # Another array already used this pass's generator slot;
                    # leave this one for the next pass.
                    projection.append(source)
                else:
                    projection.append(explode_outer(source).alias(field.name))
                    exploded = changed = True

            elif isinstance(dtype, ArrayType) and array_mode == "variant":
                # Cast to JSON string — stored as STRING in Delta
                # At read-time, use: parse_json(col) for VARIANT access
                #   or from_json(col, schema) to re-expand
                projection.append(to_json(source).alias(field.name))
                changed = True

            else:
                # Primitives, and arrays kept as-is under "preserve"/"smart"
                projection.append(source)

        if not changed:
            return df
        df = df.select(projection)


ARRAY_MODES = frozenset({"explode", "preserve", "variant", "smart"})


def _array_explodes(dtype, array_mode) -> bool:
    """Whether an array column is exploded under the given mode."""
    if array_mode == "explode":
        return True
    if array_mode == "smart":
        # Explode arrays of structs/complex, preserve arrays of primitives
        return isinstance(dtype.elementType, (StructType, ArrayType, MapType))
    return False


COLUMN_NAME_MAP_FILE = "_column_names.json"


def column_name_map_path(params: dict) -> str:
    """Where the path -> bronze name map lives.

    Beside the Auto Loader schema on purpose: drop_tables_and_checkpoints clears the
    schema location recursively, so a full_reload resets the names with the table
    instead of leaving them pinned to a table that no longer exists.
    """
    return f"{params['schema_location'].rstrip('/')}/{COLUMN_NAME_MAP_FILE}"


def load_column_name_map(params: dict) -> dict:
    """Names assigned on earlier runs; empty on the first one."""
    path = column_name_map_path(params)
    try:
        raw = dbutils.fs.head(path, 4 * 1024 * 1024)
    except Exception:
        return {}  # not created yet
    try:
        return json.loads(raw)
    except Exception as exc:
        # Carrying on would re-derive names and could rename live columns.
        raise IngestionError(f"Column name map {path} is unreadable: {exc}") from None


def save_column_name_map(params: dict, mapping: dict) -> None:
    """Persist the map, sorted so diffs between runs are readable."""
    dbutils.fs.put(
        column_name_map_path(params),
        json.dumps(mapping, indent=1, sort_keys=True),
        overwrite=True,
    )


def shorten_column_names(df, preserved_cols=None, locked=None):
    """Rename flattened columns to their shortest stable name.

    Call AFTER flatten_dataframe(). A path keeps whatever name it was first given, so
    a new source field can never rename an existing bronze column. See
    common/naming.py for the rules.

    Returns (df, updated_map) -- the caller persists the map.
    """
    final_names, updated = assign_column_names(
        df.columns, preserved_cols or set(), locked)
    return df.toDF(*final_names), updated

# COMMAND ----------

# MAGIC %md
# MAGIC ## AUTOLOADER
# MAGIC ### SETUP READ AUTOLOADER

# COMMAND ----------

# DBTITLE 1,Set Read Autoloader (with Excel support)
'''
    Set Read Autoloader
'''

# Spark doesn't know 'tsv', 'xlsx', 'xls'
FORMAT_ALIASES = {'tsv': 'csv', 'xlsx': 'excel', 'xls': 'excel'}
DEFAULT_DELIMITERS = {'tsv': '\t'}

# Excel's hard row limit, used only to clamp a measured range end. Neither the end
# row nor the end COLUMN is ever guessed: a range that names rows or columns the
# table does not have materialises them as empty, and nothing downstream can tell
# that padding apart from real data.
EXCEL_MAX_ROWS = 1048576


def _col_index_to_excel_letter(idx: int) -> str:
    """Convert 0-based column index to Excel column letter (0=A, 25=Z, 26=AA, etc.)."""
    result = ""
    idx += 1
    while idx > 0:
        idx, remainder = divmod(idx - 1, 26)
        result = chr(65 + remainder) + result
    return result


def excel_table_bounds(params: dict):
    """(last column letter, used row count) of the table, read from the landing files.

    Only called when the header is below row 1, because only then is a range needed
    at all. Neither bound is guessed:

      - an over-wide range materialises the extra COLUMNS (measured: A1:J on a
        6-column file returns 10 columns, A1:XFD returns 16384 and takes ~7 minutes);
      - an over-long range materialises the extra ROWS, which is worse, because an
        all-null row is a row. A 1,736-row file read as A1:F1000000 produced a
        999,999-row bronze table, 998,263 of them empty padding, with nothing in the
        data to mark them as not real.

    The row count is taken per file and the largest wins, since dataAddress applies
    to each file separately. Reading more rows than the smallest file has only pads
    that file to the size of the biggest one, where a count that is too small would
    silently truncate - so this errs towards the safe side on purpose.
    """
    source = params['source_file_path']
    read = (f"read_files('{source}', format => 'excel', headerRows => 0, "
            f"schemaEvolutionMode => 'none')")

    width = len(spark.sql(f"SELECT * FROM {read} LIMIT 1").columns)
    if width < 1:
        raise IngestionError(
            f"Could not read any column from {source} to size the "
            f"Excel range needed by excel_header_row={params.get('excel_header_row')}"
        )

    row = spark.sql(
        f"SELECT MAX(n) AS used_rows FROM "
        f"(SELECT _metadata.file_path AS f, COUNT(*) AS n FROM {read} GROUP BY 1)"
    ).first()
    used_rows = row["used_rows"] if row is not None else None
    if not used_rows:
        raise IngestionError(
            f"Could not read any row from {source} to size the "
            f"Excel range needed by excel_header_row={params.get('excel_header_row')}"
        )

    return _col_index_to_excel_letter(width - 1), int(used_rows)


def excel_data_address(params: dict):
    """What to pass as dataAddress, or None to let the reader find the table itself.

    Measured against the workbook reader, which accepts a sheet name or a cell range
    but never "Sheet!A1", and which materialises every column a range names:

      | dataAddress        | result                        |
      | (none)             | 6 columns, ~2s                |
      | <sheet name>       | 6 columns, ~2s                |
      | A1:F1048576        | 6 columns, ~1s                |
      | A1:J1048576        | 10 columns (4 empty), ~2s     |
      | A1:XFD1048576      | 16384 columns, ~7 minutes     |

    headerRows=1 names the columns from the first row of whatever this resolves to,
    so a range has to start on the header row.

    The end row is the last row the table actually uses, never Excel's maximum. The
    reader reports the used row count relative to the first used row, so the absolute
    end is (header_row - 1) + used_rows: exact when the used range starts at the
    header, and over by the preamble height otherwise. That direction is deliberate -
    a few padded rows are recoverable, truncated data is not.
    """
    header_row = int(params.get('excel_header_row', '').strip() or 1)
    sheet_name = params.get('excel_sheet_name', '').strip()

    if header_row > 1:
        last_col, used_rows = excel_table_bounds(params)
        end_row = min(header_row - 1 + used_rows, EXCEL_MAX_ROWS)
        return f"A{header_row}:{last_col}{end_row}"
    if sheet_name:
        return sheet_name
    return None


def parse_record_array_path(payload_record_path):
    """
    Record-array form of payload_record_path (DQ #101).
      '$.salesByAsin[*]'                      -> ['salesByAsin']
      '$.returnOrders[*].returnOrderLines[*]' -> ['returnOrders', 'returnOrderLines']
    Every segment must end in '[*]'. Anything else (empty, the field-list JSONPath form,
    plain keys) returns None and keeps the existing behaviour.
    """
    p = (payload_record_path or "").strip()
    if not re.fullmatch(r"\$(\.\w+\[\*\])+", p):
        return None
    return re.findall(r"\.(\w+)\[\*\]", p)


def setup_read_autoloader(params: dict):
    # raw_format: actual file extension on landing (e.g. 'json', 'tsv', 'xlsx')
    # file_format: Spark-compatible format (e.g. 'csv' for tsv, 'excel' for xlsx)
    # file_pattern: extension for glob filtering (falls back to raw_format when not configured)
    raw_format = params['landing_file_format'].lower().strip()
    file_format = FORMAT_ALIASES.get(raw_format, raw_format)
    # `or` rather than params.get(..., raw_format): the widget always exists, so a
    # blank value would otherwise produce the glob "*." and match no files at all.
    file_pattern = (params.get('file_pattern') or raw_format).lower().strip()

    # Determine array handling mode (default: smart for JSON, explode for others)
    array_mode = params.get('array_mode') or ('smart' if file_format == 'json' else 'explode')
    # An unknown mode is not ignorable: _array_explodes answers False for anything it does
    # not know, so a typo would quietly preserve every array instead of exploding it, and
    # the run would succeed with a different table shape.
    if array_mode not in ARRAY_MODES:
        raise IngestionError(
            f"array_mode={array_mode!r} is not one of {', '.join(sorted(ARRAY_MODES))}"
        )

    # Schema evolution is NOT available for Excel — force to 'none'
    # How different column names are handled WITHOUT schema evolution:
    #   - The schema is locked from the FIRST file ingested
    #   - Same columns, different order → matched by name (OK)
    #   - New/extra columns in later files → values go to _rescued_data as JSON
    #   - Missing columns in later files → filled with NULL
    #   - Periodically inspect _rescued_data to detect schema drift
    schema_evolution = 'none' if file_format == 'excel' else params['schema_evolution_mode']

    # 1. Initialize the reader builder
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.schemaLocation", params['schema_location'])
        .option("cloudFiles.schemaEvolutionMode", schema_evolution)
        .option("cloudFiles.cleanSource", "MOVE")
        .option("cloudFiles.cleanSource.moveDestination", params['archive_file_path'])
        .option("cloudFiles.cleanSource.retentionDuration", f"{params['archive_retention_days']} days")
        .option("rescuedDataColumn", "_rescued_data")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.useNotifications", "false")
    )

    #  1.1 Schema Hints
    if params['api_payload_schema']:
        reader = reader.option("cloudFiles.schemaHints", params['api_payload_schema'])

    # 2. Format-specific options
    if file_format == 'excel':
        # One stream carries one dataAddress, so one entity means one layout. Files with
        # a different header position or different columns belong to a different entity
        # and a different landing path; use file_pattern to split them when they share a
        # folder. Mixing them here would read the odd ones out at the wrong offset and
        # misalign their values silently.
        reader = reader.option("headerRows", "1")
        address = excel_data_address(params)
        if address:
            reader = reader.option("dataAddress", address)

        # Brace alternation, because the character class "*.xls[x]" requires the x and
        # never matches plain .xls. file_pattern commonly just repeats the format
        # ("excel"), which is not an extension and as a glob would match nothing, so
        # only a real extension or an explicit glob overrides the default.
        configured = (params.get('file_pattern') or '').lower().strip()
        if '*' in configured:
            glob = configured
        elif configured in ('xls', 'xlsx'):
            glob = f"*.{configured}"
        else:
            glob = "*.{xls,xlsx}"
        reader = reader.option("pathGlobFilter", glob)

        # schemaEvolutionMode is forced to 'none' above: Auto Loader infers the schema
        # once, stores it in schemaLocation and reuses it on every later run. Columns
        # that stop matching land in _rescued_data; inspect it to catch supplier drift.
        # Pin types with api_payload_schema (cloudFiles.schemaHints) if inference is wrong.
        print(f"   Excel: dataAddress={address or '(reader default)'}, glob={glob}")
        print(f"   Schema locked in schemaLocation; drift goes to _rescued_data")

    elif file_format == 'json':
        reader = reader.option("multiLine", "true")
        reader = reader.option("pathGlobFilter", f"*.{file_pattern}")

        # JSONPath-aware key selection for nested JSON structures.
        # Empty (including an orchestrator "null"/"None") → full schema inference.
        payload_record_path = params.get('payload_record_path', '').strip()
        record_array_path = parse_record_array_path(payload_record_path)
        if record_array_path:
            # Record-array form ($.salesByAsin[*]): normal schema inference and hints;
            # only that array's records are kept, the rest of the document is dropped
            params['_record_array_path'] = record_array_path
            print(f"   Record array: keeping only the records of {'.'.join(record_array_path)}")
        elif payload_record_path:
            selected_keys = [k.strip() for k in payload_record_path.split(',') if k.strip()]
            if selected_keys:
                if any(k.startswith('$.') for k in selected_keys):
                    roots = set()
                    leaf_fields = []
                    for jp in selected_keys:
                        stripped = jp.lstrip('$').lstrip('.')
                        m = re.match(r"^(\w+)(?:\.(\w+)|\['([^']+)'\])$", stripped)
                        if m:
                            roots.add(m.group(1))
                            field = m.group(2) or m.group(3)
                            if field:
                                leaf_fields.append(field)
                    if len(roots) == 1:
                        params['_jsonpath_root'] = roots.pop()
                        params['_jsonpath_fields'] = leaf_fields
                        # Build nested schema: root → ArrayType(selected fields as StringType)
                        # Auto Loader reads ONLY the root array with the specified fields;
                        # other top-level sections (header, attributes, …) go to _rescued_data.
                        # Missing keys in individual records naturally become NULL.
                        inner_schema = StructType(
                            [StructField(f, StringType(), True) for f in leaf_fields]
                        )
                        outer_schema = StructType(
                            [StructField(params['_jsonpath_root'], ArrayType(inner_schema), True)]
                        )
                        reader = reader.schema(outer_schema)
                        print(f"   JSONPath mode: root='{params['_jsonpath_root']}', fields ({len(leaf_fields)}): {leaf_fields}")
                        print(f"   Missing keys → NULL; other sections → _rescued_data")
                    else:
                        print(f"   JSONPath warning: multiple roots {roots}, using inference")
                else:
                    selected_schema = StructType(
                        [StructField(key, StringType(), True) for key in selected_keys]
                    )
                    reader = reader.schema(selected_schema)
                    print(f"   JSON key selection: extracting only {selected_keys}")
                    print(f"   Unselected keys will be captured in _rescued_data")

    elif file_format == 'csv':
        # Covers csv and tsv (tsv maps to the csv format above).
        separator = params['delimiter'] or DEFAULT_DELIMITERS.get(raw_format, ',')
        if separator == '\\t':  # config carrying the escape sequence as text
            separator = '\t'
        reader = reader.option("pathGlobFilter", f"*.{file_pattern}")
        reader = reader.option("sep", separator).option("header", "true")
        # Use RFC 4180 double-quote escaping instead of Spark's default backslash escaping.
        # Fixes column-shift issues when values contain embedded quotes (e.g. 6\" for inches,
        # or JSON arrays in CSV fields).
        reader = reader.option("escape", '"')
        print(f"   {raw_format.upper()}: sep={separator!r}, glob=*.{file_pattern}")

    # 3. Inject trigger limits conditionally (only if valid integer > 0)
    if positive_int(params.get('max_bytes_per_trigger')):
        reader = reader.option("cloudFiles.maxBytesPerTrigger", params['max_bytes_per_trigger'])

    if positive_int(params.get('max_files_per_trigger')):
        reader = reader.option("cloudFiles.maxFilesPerTrigger", params['max_files_per_trigger'])

    # 4. Finalize and execute load() on the reader builder
    raw_df = reader.load(params['source_file_path'])

    # 4.0a Record-array navigation: one row per element of the configured array; every
    #      other part of the document (sibling arrays, report header) is dropped, so
    #      sibling arrays can no longer cross-join (DQ #101)
    if '_record_array_path' in params:
        for part in params['_record_array_path']:
            raw_df = raw_df.filter(col(f"`{part}`").isNotNull())
            raw_df = raw_df.select(
                explode_outer(col(f"`{part}`")).alias("_record"),
                col("_rescued_data")
            )
            raw_df = raw_df.select("_record.*", "_rescued_data")
        print(f"   Record array: exploded {'.'.join(params['_record_array_path'])} into individual records")

    # 4.0 JSONPath navigation: filter to target array, explode, extract fields
    if '_jsonpath_root' in params:
        target_root = params['_jsonpath_root']
        raw_df = raw_df.filter(col(f"`{target_root}`").isNotNull())
        raw_df = raw_df.select(
            explode_outer(col(f"`{target_root}`")).alias("_record"),
            col("_rescued_data")
        )
        raw_df = raw_df.select("_record.*", "_rescued_data")
        print(f"   JSONPath: exploded '{target_root}' array into individual records")

    # 4.1 For JSON sources: preserve the original record BEFORE flattening
    #     This restores the column that existed before Flatten was implemented
    raw_col_name = None
    if file_format == 'json':
        raw_col_name = f"raw_{params['target_table']}"
        raw_df = raw_df.withColumn(raw_col_name, to_json(struct("*")))

    # Apply flatten with configurable array handling
    preserved_cols = {"_rescued_data"}
    if raw_col_name:
        preserved_cols.add(raw_col_name)
    raw_df = flatten_dataframe(raw_df, array_mode=array_mode, passthrough_extra=preserved_cols)

    # Names already handed out on earlier runs are reused, so a new source field adds a
    # column instead of renaming an existing one.
    name_map = load_column_name_map(params)
    raw_df, name_map = shorten_column_names(
        raw_df, preserved_cols=preserved_cols, locked=name_map)
    save_column_name_map(params, name_map)

    # Move raw column to the first position for readability
    if raw_col_name and raw_col_name in raw_df.columns:
        other_cols = [c for c in raw_df.columns if c != raw_col_name]
        raw_df = raw_df.select(raw_col_name, *other_cols)

    # Drop the API pagination marker, named per entity by the config column
    # next_page_tag_name. Empty, NULL or "NONE" means the payload carries none.
    # Comma-separated names are allowed for an API that paginates with more than one.
    # Matched without case, because the config records the API's spelling while the
    # flattened column keeps the payload's: config "nextToken" must still drop the
    # column "NextToken", which a case-sensitive match left in the table.
    for tag in (params.get('next_page_tag_name') or '').split(','):
        tag = tag.strip()
        if not tag or tag.upper() == 'NONE':
            continue
        matches = [c for c in raw_df.columns if c.lower() == tag.lower()]
        if matches:
            raw_df = raw_df.drop(*matches)
        else:
            print(f"next_page_tag_name='{tag}' is not a column after flattening, nothing dropped")

    log_stage(
        params,
        "setup_read_autoloader",
        f"Stream reader configured: format='{file_format}', array_mode='{array_mode}', "
        f"schema_evolution='{schema_evolution}'",
    )

    return raw_df

# COMMAND ----------

# MAGIC %md
# MAGIC ### SETUP WRITE AUTOLOADER

# COMMAND ----------

# DBTITLE 1,Setup Write Autoloader
def setup_write_autoloader(raw_df, params: dict):

    target_full_name = f"{params['target_catalog']}.{params['target_schema']}.{params['target_table']}"

    # Landing date, file time and account, read from each row's own file (_metadata).
    # Files land in <dataset>/[<account>/]<yyyy-MM-dd>/<file>, and account_map declares which
    # accounts exist: the path says WHICH account a file belongs to, the config says WHETHER it is
    # one. So both account columns are taken from account_map, not from the raw path segment --
    # source_profile_id is the key that matched and source_account_name its value. A folder the map
    # does not declare (a typo, a scratch folder, an Amazon Ads profile nobody has added yet) is not
    # an account: both columns record NULL, which is visible in a DQ check, instead of entering
    # bronze as though it were a real account. Adding the folder to account_map is what admits it.
    raw_map = params.get('account_map') or ''
    account_map = json.loads(raw_map) if raw_map else {}
    dataset_folder = params['source_file_path'].rstrip('/').split('/')[-1]
    account_rx = rf"/{re.escape(dataset_folder)}/([^/]+)/\d{{4}}-\d{{2}}-\d{{2}}/[^/]+$"

    date_str = F.regexp_extract(F.col("_metadata.file_path"), r"/(\d{4}-\d{2}-\d{2})/[^/]+$", 1)
    folder = F.regexp_extract(F.col("_metadata.file_path"), account_rx, 1)
    account = F.when(folder != "", folder)
    if len(account_map) == 1:
        # single-account table: files landed before the account folder existed are that account
        account = F.coalesce(account, F.lit(next(iter(account_map))))
    if account_map:
        map_col = F.create_map(*[F.lit(x) for kv in account_map.items() for x in kv])
        account_name = F.try_element_at(map_col, account)
        profile_id = F.when(account.isin(*account_map.keys()), account)
    else:
        account_name = F.lit(None).cast("string")
        profile_id = F.lit(None).cast("string")

    df_out = raw_df.withColumns({
        "surrogate_key": F.expr("uuid()"),
        "source_file_name": F.col("_metadata.file_name"),
        "source_file_path": F.col("_metadata.file_path"),
        "landing_date": F.when(date_str != "", F.to_date(date_str)),
        "landing_file_time": F.col("_metadata.file_modification_time"),
        "source_profile_id": profile_id,
        "source_account_name": account_name,
        # Ingestion family, from the `family` parameter the orchestrator sends
        # (run_sequence // 100 = source_master_id). LONG, to match the column the
        # finance bronze tables and the config table already carry. A manual run
        # sends nothing and records NULL rather than failing.
        "source_master_id": F.lit(optional_int(params.get('family'))).cast("long"),
        "ingestion_timestamp": F.current_timestamp(),
        "edp_run_id": F.lit(params['edp_run_id']),
        "source_owner": F.lit(params['source_owner']),
        "source_entity_name": F.lit(params['source_entity_name']),
        "bronze_entity_id": F.lit(params['bronze_entity_id'])
    })

    # Enable column mapping as a table property (compatible with serverless compute)
    if not spark.catalog.tableExists(target_full_name):
        DeltaTable.createIfNotExists(spark) \
            .tableName(target_full_name) \
            .addColumns(df_out.schema) \
            .property("delta.columnMapping.mode", "name") \
            .execute()
    else:
        spark.sql(f"ALTER TABLE {target_full_name} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")

    query = (
        df_out.writeStream
        .option("checkpointLocation", params['checkpoint_path'])
        .option("mergeSchema", "true")
        .outputMode("append")
        .trigger(availableNow=True) # Forces processing of all available files in optimized batches
        .format("delta")
        .toTable(target_full_name)
    )

    # Any connection break, storage permission failure, bad data format or schema
    # mismatch during live execution surfaces here and is raised to main().
    query.awaitTermination()

    metrics = stream_metrics(query)

    log_stage(
        params,
        "setup_write_autoloader",
        f"Write completed. Rows: {metrics['numInputRows']} "
        f"across {metrics['numBatches']} batch(es)",
    )

    return metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## DELTA SHARING

# COMMAND ----------

# DBTITLE 1,Delta Sharing change data feed
def target_full_name(params: dict) -> str:
    """catalog.schema.table of the bronze target. Used by both ingestion patterns."""
    return f"{params['target_catalog']}.{params['target_schema']}.{params['target_table']}"


def has_change_data_feed(table_name: str, probe_days: int):
    """Return (True, None) when the change feed is readable, or (False, reason).

    Checks the table property first. A share does not always expose its properties, so
    when the property is absent the feed itself is probed.

    The probe window must stay inside the provider's retention: a start point older than
    the retained history raises, which would report a perfectly good feed as missing and
    silently stop ingestion. validate_retention_window enforces that.
    """
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()}
    if props.get("delta.enableChangeDataFeed", "false").lower() == "true":
        return True, None

    try:
        spark.sql(f"""
            SELECT 1 FROM table_changes('{table_name}',
                date_format(current_timestamp() - INTERVAL {int(probe_days)} DAY,
                            'yyyy-MM-dd HH:mm:ss')) LIMIT 1
        """).collect()
        return True, None
    except Exception as exc:
        text = str(exc)
        first_line = text.splitlines()[0][:300]
        if "PERMISSION_DENIED" in text:
            reason = f"Access denied when reading change feed: {first_line}"
        elif "DS_FAILED_REQUEST" in text or "UnexpectedHttpStatus" in text:
            reason = f"The sharing server rejected the change feed request: {first_line}"
        else:
            reason = f"Could not read change feed: {first_line}"
        return False, reason


def check_retention_gap(params: dict):
    """How long since the last ingested change, against the provider's history window.

    Past that window the stream can no longer resume and the only recovery is a full
    reload, which duplicates rows in an append-only bronze. Returns None on the first
    run (no table, or no rows yet).
    """
    target = target_full_name(params)
    retention_days = float(params['retention_days'])

    if not spark.catalog.tableExists(target):
        return None

    row = spark.sql(f"""
        SELECT MAX(_ingested_at) AS last_run,
               (unix_timestamp(current_timestamp()) - unix_timestamp(MAX(_ingested_at)))
                   / 86400.0 AS gap_days
        FROM {target}
    """).first()

    if row is None or row["gap_days"] is None:
        return None

    gap_days = float(row["gap_days"])
    if gap_days >= retention_days:
        status = "PAST_RETENTION"
    elif gap_days >= retention_days * 0.7:
        status = "APPROACHING_RETENTION"
    else:
        status = "OK"

    if status != "OK":
        print(f"   WARNING retention: {gap_days:.1f} days since the last ingested change, "
              f"provider keeps {retention_days}. Past that window the stream cannot "
              f"resume and needs a full reload.")

    return {"status": status, "gap_days": round(gap_days, 2),
            "retention_days": retention_days, "last_run": str(row["last_run"])}


def read_change_feed(params: dict):
    """Streaming DataFrame of a shared table's change data feed.

    Each row is an insert, update_preimage, update_postimage or delete, with
    _change_type, _commit_version and _commit_timestamp added.
    """
    reader = spark.readStream.format("deltaSharing").option("readChangeFeed", "true")

    if params['schema_tracking'].lower() == 'true':
        # Carries an additive source schema change across restarts. Without it the
        # stream dead-ends on a new column and the only recovery is deleting the
        # checkpoint, which reloads the whole snapshot into an append-only table.
        reader = reader.option("schemaTrackingLocation", f"{params['checkpoint_path']}/_schema")

    if params['starting_version']:
        reader = reader.option("startingVersion", params['starting_version'])

    return reader.table(params['source_table'])


def write_change_feed_to_bronze(changes_df, params: dict) -> dict:
    """Append the change rows to bronze and wait for the stream to finish.

    Kept separate from setup_write_autoloader: that one derives per-row lineage from
    _metadata (landing file name, landing date, account), none of which a shared table
    has.
    """
    query = (changes_df
             .withColumn("_ingested_at", F.current_timestamp())  # when the row reached bronze
             .withColumn("edp_run_id", F.lit(params['edp_run_id']))
             .writeStream
             .format("delta")
             .outputMode("append")
             .option("checkpointLocation", params['checkpoint_path'])
             .option("mergeSchema", "true")  # accept columns the provider adds
             .trigger(availableNow=True)
             .toTable(target_full_name(params)))

    # Any connection break, permission failure or schema mismatch during execution
    # surfaces here and is raised to main().
    query.awaitTermination()
    return stream_metrics(query)


def run_delta_sharing(params: dict) -> dict:
    """Ingest one shared table's change data feed into bronze."""
    log_stage(params, "check_retention_gap", "Measuring the gap since the last ingested change")
    retention = check_retention_gap(params)

    log_stage(params, "check_cdf", f"Checking the change feed of {params['source_table']}")
    cdf_ok, cdf_reason = has_change_data_feed(
        params['source_table'], int(float(params['cdf_probe_days'])))
    if not cdf_ok:
        raise IngestionError(
            f"{params['source_table']}: change data feed is not readable, "
            f"ingestion did not start. {cdf_reason}"
        )

    log_stage(params, "read_change_feed", "Change feed is readable, starting ingestion")
    changes_df = read_change_feed(params)

    log_stage(params, "write_change_feed_to_bronze",
              f"Appending change rows to {target_full_name(params)}")
    metrics = write_change_feed_to_bronze(changes_df, params)
    if retention:
        metrics["retention"] = retention
    return metrics

# COMMAND ----------

# DBTITLE 1,Per-run record counts
def run_marker():
    """A timestamp from Spark's clock, so it compares cleanly with current_timestamp()."""
    return spark.sql("SELECT current_timestamp() AS ts").first()["ts"]


def target_table_state(params: dict) -> dict:
    """The table's size and Delta version after this run, for the audit row.

    target_row_count is the reconciliation number: a run that reports SUCCESS but
    does not grow the table by inserted_row_count is the failure mode no other
    column catches. Delta answers COUNT(*) from per-file statistics rather than
    scanning, so it costs about a second even on a few million rows.

    target_table_version pins the audit row to an exact version, so VERSION AS OF
    can reproduce precisely what the run produced. DESCRIBE HISTORY returns newest
    first, hence LIMIT 1 instead of MAX(version) over the whole history.

    Never raises: these are audit numbers, and failing to read one must not turn a
    successful ingestion into a failed run.
    """
    state = {"targetRowCount": None, "targetTableVersion": None}
    target = target_full_name(params)
    try:
        if not spark.catalog.tableExists(target):
            return state
        state["targetRowCount"] = int(
            spark.sql(f"SELECT COUNT(*) AS n FROM {target}").first()["n"]
        )
        row = spark.sql(f"SELECT version FROM (DESCRIBE HISTORY {target}) LIMIT 1").first()
        if row is not None:
            state["targetTableVersion"] = int(row["version"])
    except Exception as read_error:
        print(f"target table state unavailable ({type(read_error).__name__}): {read_error}")
    return state


def count_rescued_rows(params: dict, since) -> int:
    """Rows this run put into _rescued_data: schema drift shows up here first.

    Scoped to this run, so the cost does not grow with the table.
    """
    target = target_full_name(params)
    if not spark.catalog.tableExists(target):
        return None
    row = spark.sql(
        f"SELECT COUNT(*) AS n FROM {target} "
        f"WHERE ingestion_timestamp >= :since AND _rescued_data IS NOT NULL",
        args={"since": since},
    ).first()
    return int(row["n"]) if row else None


def count_change_types(params: dict, since) -> dict:
    """Split this run's change rows by _change_type (Delta Sharing only).

    A change log records inserts, updates and deletes, so one "rows written" number
    hides what actually happened.
    """
    target = target_full_name(params)
    if not spark.catalog.tableExists(target):
        return {}
    rows = spark.sql(
        f"SELECT _change_type, COUNT(*) AS n FROM {target} "
        f"WHERE _ingested_at >= :since GROUP BY _change_type",
        args={"since": since},
    ).collect()
    counts = {r["_change_type"]: int(r["n"]) for r in rows}
    return {
        "insertedRows": counts.get("insert"),
        "updatedRows": counts.get("update_postimage"),
        "deletedRows": counts.get("delete"),
    }

# COMMAND ----------

# DBTITLE 1,Main Execution
def audit_source_fields(params: dict, pattern: str) -> dict:
    """Which parameter names the source object, per pattern.

    build_audit_row defaults to landing_file_name / source_file_path, which is the Auto
    Loader's source; a shared table is named by source_table instead.
    """
    if pattern == "DELTA_SHARING":
        return {"source_object": params.get("source_table", ""),
                "source_path": params.get("source_table", "")}
    return {}


def write_run_audit(params: dict, pattern: str, status: str, started,
                    metrics=None, error=None) -> None:
    """Write the one audit row for this run, to the table that matches the pattern.

    AUTOLOADER goes to autoloader_run_audit, which is shaped for file ingestion.
    DELTA_SHARING stays on ingestion_run_audit: the Auto Loader table has no
    updated_row_count or deleted_row_count, and the insert/update/delete split is the
    only number a change-feed run really reports.
    """
    if pattern == "AUTOLOADER":
        write_audit(spark, params, build_autoloader_audit_row(
            params, status=status, started=started,
            created_by="autoloader_ingest", metrics=metrics, error=error),
            table_suffix=AUTOLOADER_AUDIT_TABLE_SUFFIX)
        return

    write_audit(spark, params, build_audit_row(
        params, run_status=status, started=started,
        ingestion_type=pattern, created_by="autoloader_ingest",
        metrics=metrics, error=error,
        **audit_source_fields(params, pattern)))


def main():
    """
    Run one entity end to end.

    Raises on failure so the Databricks run ends as FAILED and the orchestrator
    (Airflow, job retries, alerts) sees it. The audit row is written exactly
    once, by this function, whatever the outcome.
    """
    started = datetime.now(timezone.utc)
    params = read_params()
    # Best guess until validation resolves it, so a failure before that is still audited.
    pattern = "AUTOLOADER"

    try:
        pattern = validate_params(params)

        # api_payload_schema and account_map only feed the Auto Loader reader and writer,
        # so DELTA_SHARING does not depend on the entity config table at all.
        if pattern == "AUTOLOADER":
            params.update(load_entity_config(params))

        if params['full_reload'].lower() == 'true':
            log_stage(params, "full_reload",
                      "Dropping target table, checkpoint and schema location before reading")
            drop_tables_and_checkpoints(params)

        # Taken before the write so the per-run counts below can be scoped to it.
        since = run_marker()

        if pattern == "DELTA_SHARING":
            metrics = run_delta_sharing(params)
            metrics.update(count_change_types(params, since))
        else:
            raw_df = setup_read_autoloader(params)
            raw_df.printSchema()
            metrics = setup_write_autoloader(raw_df, params)
            metrics["rescuedRows"] = count_rescued_rows(params, since)
            metrics.update(target_table_state(params))

        log_stage(params, "PIPELINE MAIN EXECUTION",
                  f"Pipeline completed successfully. Rows: {metrics['numInputRows']}")
        write_run_audit(params, pattern, "SUCCESS", started, metrics=metrics)
        return metrics

    except Exception as error:
        write_run_audit(params, pattern, "FAILED", started, error=error)
        raise


if __name__ == "__main__":
    main()
