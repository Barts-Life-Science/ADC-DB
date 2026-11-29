"""Spark implementation of the deterministic Bronze pathology sidecars.

The module is intentionally environment-parameterised. It defaults to `8_dev`
and contains no production publication or downstream activation code.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Mapping, Sequence

from pathology_contracts import (
    CONTRACTS,
    AMR_CONTRACTS,
    LOOKUP_CONTRACTS,
    AMR_LOOKUP_CONTRACTS,
    CONTRACT_VERSION,
    Contract,
    all_create_ddls,
    contract,
)
from pathology_rules import PARSER_VERSION


@dataclass(frozen=True)
class PipelineConfig:
    bronze_schema: str = "8_dev.bronze"
    lookup_schema: str = "8_dev.lookup"
    map_pathology_table: str = "4_prod.bronze.map_pathology"
    sample_table: str = "4_prod.raw.path_patient_samplelevel"
    result_table: str = "4_prod.raw.path_patient_resultlevel"
    master_orderable_table: str = "4_prod.raw.path_master_orderables"
    master_result_table: str = "4_prod.raw.path_master_resultable"
    omop_concept_table: str = "3_lookup.omop.concept"
    # STM_SPECIMEN_TYPE_V1/pipeline: Cerner specimen type / body site / activity type sources.
    order_detail_table: str = "4_prod.raw.mill_order_detail"
    orders_table: str = "4_prod.raw.mill_orders"
    code_value_table: str = "3_lookup.mill.mill_code_value"
    # PATH_XARM_20261128: TFC/Cerner result pairing is on (TFC preferred; gold keeps the preferred copy).
    enable_result_equivalence: bool = True
    arm_pair_table: str = "3_lookup.omop.pathology_test_arm_pair"
    # COREFIX_20261124 WS5: governed test map (requested-test concepts) and the Cerner order catalogue.
    test_concept_map_table: str = "3_lookup.omop.pathology_test_concept_map"
    order_catalog_table: str = "3_lookup.mill.mill_order_catalog"


def _imports():
    from delta.tables import DeltaTable
    from pyspark.sql import Window, functions as F, types as T

    return DeltaTable, Window, F, T


def qn(value: str) -> str:
    return ".".join(f"`{part.replace('`', '``')}`" for part in value.split("."))


def table_exists(spark, table_name: str) -> bool:
    return bool(spark.catalog.tableExists(table_name))


def _ensure_schema(spark, schema_name: str, comment: str) -> None:
    statement = f"CREATE SCHEMA IF NOT EXISTS {qn(schema_name)} COMMENT '{comment}'"
    try:
        spark.sql(statement)
    except Exception as create_error:
        # The weekly principal may have USE/CREATE TABLE rights in an existing schema
        # without CREATE SCHEMA. The idempotent statement is not required in that case.
        message = str(create_error).upper()
        permission_tokens = {
            "PERMISSION_DENIED",
            "INSUFFICIENT_PERMISSIONS",
            "INSUFFICIENT_PRIVILEGES",
            "NOT_AUTHORIZED",
        }
        if not any(token in message for token in permission_tokens):
            raise
        try:
            spark.sql(f"DESCRIBE SCHEMA {qn(schema_name)}").collect()
        except Exception:
            raise create_error


def ensure_contracts(spark, config: PipelineConfig) -> None:
    _ensure_schema(
        spark,
        config.bronze_schema,
        "Development pathology sidecars; production promotion is human-gated",
    )
    _ensure_schema(
        spark,
        config.lookup_schema,
        "Development twins of governed pathology lookup assets",
    )
    for ddl in all_create_ddls(config.bronze_schema, config.lookup_schema):
        spark.sql(ddl)
    # CREATE TABLE IF NOT EXISTS deliberately preserves comments and history. Apply
    # additive contract evolution explicitly rather than using CREATE OR REPLACE.
    for schema_name, items in (
        (config.bronze_schema, CONTRACTS + AMR_CONTRACTS),
        (config.lookup_schema, LOOKUP_CONTRACTS + AMR_LOOKUP_CONTRACTS),
    ):
        for item in items:
            table_name = f"{schema_name}.{item.name}"
            existing = {field.name.lower() for field in spark.table(table_name).schema.fields}
            for column in item.columns:
                if column.name.lower() not in existing:
                    comment = column.comment.replace("'", "''")
                    spark.sql(
                        f"ALTER TABLE {qn(table_name)} ADD COLUMNS "
                        f"(`{column.name}` {column.data_type} COMMENT '{comment}')"
                    )
    ensure_internal_tables(spark, config)
    create_views(spark, config)


def create_views(spark, config: PipelineConfig) -> None:
    """Publish only logical convenience views; never duplicate the 1.9B-row fact."""

    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {qn(config.bronze_schema)}.map_pathology_enriched
        COMMENT 'Logical join of map_pathology to canonical accession/report/result sidecars; no result text is rematerialized.'
        AS
        SELECT
          mp.*,
          src.pathology_accession_id,
          src.source_accession_id,
          src.link_status AS accession_link_status,
          src.link_confidence AS accession_link_confidence,
          src.person_projection_status,
          acc.lab_series,
          acc.lab_series_desc,
          acc.discipline AS pathology_discipline,
          acc.clinical_details,
          acc.tlcs_requested,
          eq.canonical_result_id,
          eq.report_version_id AS canonical_report_version_id,
          eq.representation_role,
          eq.preferred_result_ind,
          eq.lifecycle_status AS canonical_result_lifecycle_status,
          eq.is_current AS canonical_result_is_current
        FROM {qn(config.map_pathology_table)} mp
        LEFT JOIN {qn(config.bronze_schema)}.map_pathology_accession_source src
          ON src.source_system = CASE WHEN mp.source_table='raw' THEN 'TFC_LIMS' ELSE 'CERNER' END
         AND src.source_parent_key=mp.source_parent_key
         AND src.is_current=TRUE
        LEFT JOIN {qn(config.bronze_schema)}.map_pathology_accession acc
          ON acc.pathology_accession_id=src.pathology_accession_id
        LEFT JOIN {qn(config.bronze_schema)}.map_pathology_result_equivalence eq
          ON eq.source_record_key=mp.source_record_key
        """
    )
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {qn(config.bronze_schema)}.map_pathology_preferred
        COMMENT 'Current preferred source representation per canonical pathology result; unresolved identity remains visible and flagged.'
        AS
        SELECT *
        FROM {qn(config.bronze_schema)}.map_pathology_enriched
        WHERE coalesce(preferred_result_ind, TRUE)=TRUE
          AND coalesce(canonical_result_is_current, TRUE)=TRUE
          AND coalesce(canonical_result_lifecycle_status, 'unknown')
              NOT IN ('entered_in_error','cancelled')
        """
    )


def ensure_internal_tables(spark, config: PipelineConfig) -> None:
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_expansion_state (
          source_name STRING COMMENT 'Logical CDF source name',
          table_name STRING COMMENT 'Fully-qualified Delta source table',
          last_delta_version BIGINT COMMENT 'Last successfully committed source version',
          last_success_at TIMESTAMP COMMENT 'Successful pipeline completion time',
          run_id STRING COMMENT 'Run that committed this state',
          contract_version STRING COMMENT 'Expansion contract version'
        ) USING DELTA
        COMMENT 'Internal restart state for the deterministic pathology expansion.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_expansion_run_log (
          run_id STRING,
          started_at TIMESTAMP,
          completed_at TIMESTAMP,
          mode STRING,
          status STRING,
          stage STRING,
          source_parent_count BIGINT,
          match_group_count BIGINT,
          inserted_rows BIGINT,
          updated_rows BIGINT,
          deleted_rows BIGINT,
          message STRING,
          contract_version STRING
        ) USING DELTA
        COMMENT 'Restartable stage log and CDF-churn evidence for pathology sidecars.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_identity_audit (
          audit_run_id STRING,
          audit_name STRING,
          audit_group STRING,
          row_count BIGINT,
          distinct_patient_count BIGINT,
          collision_count BIGINT,
          metric_value DOUBLE,
          evidence_json STRING,
          audited_at TIMESTAMP,
          contract_version STRING
        ) USING DELTA
        COMMENT 'Evidence required before approving accession-link and equivalence rules.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_genetics_gold_report (
          gold_report_id STRING COMMENT 'Stable labelled report identifier',
          report_version_id STRING COMMENT 'Report version under evaluation',
          profile_id STRING COMMENT 'Expected parser profile',
          format_era STRING COMMENT 'Named report-format era',
          site_code STRING COMMENT 'Source site stratum',
          expected_overall_result_status STRING COMMENT 'detected, not_detected, indeterminate, failed, or unknown',
          amendment_ind BOOLEAN COMMENT 'Whether the case tests amendment/supersession handling',
          labelled_by STRING COMMENT 'Accountable data owner; v1 owner is Ben',
          labelled_at TIMESTAMP COMMENT 'Labelling time',
          adjudication_notes STRING COMMENT 'Data-team adjudication notes'
        ) USING DELTA
        COMMENT 'Ben-owned report-level gold set for deterministic genetics validation.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_genetics_gold_finding (
          gold_finding_id STRING COMMENT 'Stable expected-finding identifier',
          gold_report_id STRING COMMENT 'Parent labelled report',
          reported_gene_symbol STRING COMMENT 'Expected reported symbol',
          hgvs_c_raw STRING COMMENT 'Expected raw coding HGVS',
          hgvs_p_raw STRING COMMENT 'Expected raw protein HGVS',
          detection_status STRING COMMENT 'Expected detection status',
          evidence_text STRING COMMENT 'Expected evidence text where labelled'
        ) USING DELTA
        COMMENT 'Finding-level labels for deterministic genetics precision, recall, and HGVS-fidelity gates.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_parser_validation (
          validation_run_id STRING,
          profile_id STRING,
          format_era STRING,
          report_count BIGINT,
          positive_count BIGINT,
          negative_count BIGINT,
          amendment_count BIGINT,
          true_positive_count BIGINT,
          false_positive_count BIGINT,
          false_negative_count BIGINT,
          precision DOUBLE,
          recall DOUBLE,
          raw_hgvs_fidelity DOUBLE,
          panel_list_leakage_count BIGINT,
          passed BOOLEAN,
          accountable_owner STRING,
          validated_at TIMESTAMP,
          contract_version STRING
        ) USING DELTA
        COMMENT 'Parser release evidence; release thresholds are 99% precision, 95% recall, 100% raw-HGVS fidelity, and zero panel-list leakage.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {qn(config.bronze_schema)}.pathology_validation_result (
          validation_run_id STRING,
          check_name STRING,
          severity STRING,
          passed BOOLEAN,
          observed_value DOUBLE,
          threshold_value DOUBLE,
          detail STRING,
          validated_at TIMESTAMP,
          contract_version STRING
        ) USING DELTA
        COMMENT 'Executable release and data-quality checks for pathology sidecars.'
        TBLPROPERTIES ('delta.enableChangeDataFeed'='true',
                       'delta.deletedFileRetentionDuration'='interval 30 days')
        """
    )


def _sync_contract(df, item: Contract):
    _, _, F, _ = _imports()
    data_types = {column.name: column.data_type for column in item.columns}
    for name, data_type in data_types.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(data_type))
        else:
            df = df.withColumn(name, F.col(name).cast(data_type))
    return df.select(*data_types)


def _with_payload_hash(df, item: Contract):
    _, _, F, _ = _imports()
    excluded = {"source_payload_hash", "contract_version", "ADC_UPDT"}
    payload_columns = [
        column.name for column in item.columns if column.name not in excluded
    ]
    return (
        df.withColumn(
            "source_payload_hash",
            F.xxhash64(*[F.col(name) for name in payload_columns]),
        )
        .withColumn("contract_version", F.lit(CONTRACT_VERSION))
        .withColumn("ADC_UPDT", F.current_timestamp())
    )


def _merge_condition(keys: Sequence[str]) -> str:
    return " AND ".join(f"t.`{key}` <=> s.`{key}`" for key in keys)


def merge_contract(
    spark,
    table_name: str,
    frame,
    item: Contract,
    *,
    delete_not_matched: bool = False,
    stale_update: Mapping[str, object] | None = None,
    validate_stage_keys: bool = True,
) -> dict[str, int]:
    """Keyed, hash-guarded MERGE that never restamps unchanged rows."""

    DeltaTable, _, F, _ = _imports()
    frame = _sync_contract(_with_payload_hash(frame, item), item)
    if validate_stage_keys:
        duplicate = (
            frame.groupBy(*item.keys).count().filter(F.col("count") > 1).limit(10).collect()
        )
        if duplicate:
            raise RuntimeError(
                f"{item.name} stage contains duplicate keys: "
                + ", ".join(str(row.asDict()) for row in duplicate)
            )

    # Production tables can carry additive serve-time columns (for example
    # anon_report_text) that are deliberately outside the pathology contract.  An
    # updateAll/insertAll merge incorrectly requires those columns in the source
    # frame.  Write only contract-owned columns so additive columns are retained on
    # update and receive their target defaults/nulls on insert.
    contract_values = {
        column.name: f"s.`{column.name}`"
        for column in item.columns
    }
    builder = (
        DeltaTable.forName(spark, table_name)
        .alias("t")
        .merge(frame.alias("s"), _merge_condition(item.keys))
        .whenMatchedUpdate(
            condition="NOT (t.source_payload_hash <=> s.source_payload_hash)",
            set=contract_values,
        )
        .whenNotMatchedInsert(values=contract_values)
    )
    if delete_not_matched:
        builder = builder.whenNotMatchedBySourceDelete()
    elif stale_update:
        builder = builder.whenNotMatchedBySourceUpdate(
            set={name: value for name, value in stale_update.items()}
        )
    result = builder.execute()
    result_rows = result.take(1) if result is not None else []
    row = result_rows[0].asDict() if result_rows else {}
    return {
        "inserted": int(row.get("num_inserted_rows", 0) or 0),
        "updated": int(row.get("num_updated_rows", 0) or 0),
        "deleted": int(row.get("num_deleted_rows", 0) or 0),
        "affected": int(row.get("num_affected_rows", 0) or 0),
    }


def reconcile_scoped_stale(
    spark,
    table_name: str,
    frame,
    item: Contract,
    scope_frame,
    scope_column: str,
    *,
    mark_inactive: bool = False,
) -> int:
    """Delete or inactivate stale rows inside recomputed match/accession groups."""

    DeltaTable, _, F, _ = _imports()
    scoped_target = spark.table(table_name).join(
        scope_frame.select(scope_column).dropDuplicates(), scope_column, "inner"
    )
    stale = scoped_target.join(frame.select(*item.keys), list(item.keys), "left_anti").select(
        *item.keys
    )
    builder = DeltaTable.forName(spark, table_name).alias("t").merge(
        stale.alias("s"), _merge_condition(item.keys)
    )
    if mark_inactive:
        result = builder.whenMatchedUpdate(
            set={"is_current": F.lit(False), "ADC_UPDT": F.current_timestamp()}
        ).execute()
    else:
        result = builder.whenMatchedDelete().execute()
    result_rows = result.take(1) if result is not None else []
    row = result_rows[0].asDict() if result_rows else {}
    return int(row.get("num_affected_rows", 0) or 0)


def _active_filter(spark, table_name: str) -> str:
    columns = {column.lower() for column in spark.table(table_name).columns}
    return "ADC_Deleted IS NULL" if "adc_deleted" in columns else "TRUE"


def _normalize_lab_no(column):
    _, _, F, _ = _imports()
    return F.upper(F.regexp_replace(F.trim(column.cast("string")), "[^A-Za-z0-9]", ""))


def _source_date(frame_alias: str = ""):
    _, _, F, _ = _imports()
    prefix = f"{frame_alias}." if frame_alias else ""
    return F.coalesce(
        F.col(prefix + "sample_dt"),
        F.col(prefix + "request_dt"),
        F.col(prefix + "report_dt"),
    )


# STM_SPECIMEN_TYPE_V1/pipeline: specimen type is keyed (source_system, code). Cerner codes are codeset-2052 CODE_VALUEs from
# mill_order_detail; LIMS codes are LIMS-local mnemonics, namespaced per LIMSNo and, only where
# map_pathology_specimen_type carries a WkgCode-split key (rule wkg_split_v1), per WkgCode.
SPECIMEN_MAP_TABLE = "map_pathology_specimen_type"
CERNER_SPECIMEN_SYSTEM = "urn:cerner:codeset:2052"
CERNER_BODY_SITE_SYSTEM = "urn:cerner:codeset:1028"
RAW_SPECIMEN_SYSTEM = "urn:barts:pathology:specimen-type:tfc:lims"
RAW_BODY_SITE_SYSTEM = "urn:barts:pathology:body-site:tfc:lims"
ORDERABLES_SPECIMEN_SYSTEM = "urn:barts:pathology:specimen-type:tfc:orderables"
TLC_SPLIT_PATTERN = r"\s*(?:[,;|]|\r?\n|\t)\s*"
DISCIPLINE_RULE_VERSION = "discipline_v1"
# (rule, input, values, discipline), after the S/N/E lab-series rules; the first match wins.
DISCIPLINE_RULES = (
    ("wkg:INF|MIC|MICR|MB|VIR", "wkg", ("INF", "MIC", "MICR", "MB", "VIR"), "microbiology"),
    ("wkg:BHI", "wkg", ("BHI",), "blood_science"),
    ("wkg:BT", "wkg", ("BT",), "transfusion"),
    ("wkg:CP", "wkg", ("CP",), "cellular_pathology"),
    ("activity:Micro", "activity", ("Micro",), "microbiology"),
    ("activity:Blood Bank", "activity", ("Blood Bank",), "transfusion"),
    ("activity:General Lab", "activity", ("General Lab",), "blood_science"),
)


def specimen_map_table(config: PipelineConfig) -> str:
    return f"{config.bronze_schema}.{SPECIMEN_MAP_TABLE}"


def normalize_specimen_code(column):
    """Upper/trim; blank becomes NULL. Map keys are stored in this form."""
    _, _, F, _ = _imports()
    value = F.upper(F.trim(column.cast("string")))
    return F.when(F.length(value) > 0, value)


def specimen_split_keys(spark, config: PipelineConfig):
    """WkgCode-split LIMS keys, read from the map itself."""
    _, _, F, _ = _imports()
    return (
        spark.table(specimen_map_table(config))
        .filter(F.col("specimen_type_source_system").rlike(r":tfc:lims[0-9]+:"))
        .select(
            F.col("specimen_type_source_system").alias("_split_system"),
            F.col("specimen_type_code").alias("_split_code"),
        )
        .dropDuplicates()
    )


def raw_specimen_system(frame, split_keys, lims_column: str, wkg_column: str, code_column: str):
    """Add specimen_type_source_system to LIMS rows whose `code_column` is already normalised."""
    _, _, F, _ = _imports()
    base = F.concat(F.lit(RAW_SPECIMEN_SYSTEM), F.col(lims_column).cast("string"))
    split_system = F.concat(base, F.lit(":"), F.upper(F.trim(F.col(wkg_column))))
    return (
        frame.join(
            F.broadcast(split_keys),
            (F.col("_split_system") == split_system) & (F.col("_split_code") == F.col(code_column)),
            "left",
        )
        .withColumn(
            "specimen_type_source_system",
            F.when(F.col(code_column).isNotNull(), F.coalesce(F.col("_split_system"), base)),
        )
        .drop("_split_system", "_split_code")
    )


def specimen_map_columns(spark, config: PipelineConfig):
    """Map rows (unique on system, code) renamed for joining onto accessions and isolates."""
    _, _, F, _ = _imports()
    return spark.table(specimen_map_table(config)).select(
        F.col("specimen_type_source_system").alias("_map_system"),
        F.col("specimen_type_code").alias("_map_code"),
        F.col("specimen_type_display").alias("_map_display"),
        F.col("specimen_type_snomed_code").alias("_map_snomed_code"),
        F.col("specimen_type_omop_concept_id").cast("long").alias("_map_omop_concept_id"),
        "specimen_type_map_method",
        "specimen_type_map_rule_id",
        "specimen_type_map_version",
        F.col("specimen_type_map_cosine").cast("double").alias("specimen_type_map_cosine"),
        "specimen_type_map_scoring_model",
        "specimen_type_map_status",
    )


def join_specimen_map(frame, spark, config: PipelineConfig):
    """Fill specimen_type_snomed_code, _omop_concept_id and the six map provenance columns."""
    _, _, F, _ = _imports()
    return (
        frame.join(
            F.broadcast(specimen_map_columns(spark, config)),
            (F.col("_map_system") == F.col("specimen_type_source_system"))
            & (F.col("_map_code") == F.col("specimen_type_code")),
            "left",
        )
        .withColumn("specimen_type_snomed_code", F.col("_map_snomed_code"))
        .withColumn("specimen_type_omop_concept_id", F.col("_map_omop_concept_id"))
    )


# PATH_EXPANSION_SCOPED_STAGES_V1 (2026-11-01): the weekly incremental run touches ~1M parents, but its scoped joins
# were shuffled hash joins against whole tables (map_pathology 184 GiB, mill_order_detail 9.9bn rows), so every run
# moved terabytes across the network and lost workers mid-shuffle. Staged key sets up to this many rows are broadcast
# instead: each large table is then filtered where it is read and is never shuffled. Larger key sets (a near-full
# week) fall back to the shuffled join, which gives the same rows.
SCOPE_BROADCAST_KEY_LIMIT = 10_000_000


def _broadcast_keys(keys):
    """Broadcast a staged key frame when it holds at most SCOPE_BROADCAST_KEY_LIMIT rows; otherwise return it as is.

    `keys` should read a staged (materialized) table, so the count is cheap and the broadcast side is stable.
    """
    _, _, F, _ = _imports()
    return F.broadcast(keys) if keys.count() <= SCOPE_BROADCAST_KEY_LIMIT else keys


def _cerner_order_specimen(spark, config: PipelineConfig, order_ids=None):
    """One SPECIMEN TYPE and one BODYSITE per order (deterministic pick), and the order activity type.

    PATH_EXPANSION_SCOPED_STAGES_V1: with `order_ids` (a staged one-column `order_id` frame), mill_order_detail
    (9.9bn rows) and mill_orders are cut to those orders before the window and the aggregate. Both are keyed by
    order_id, so the result for each kept order is unchanged; both tables are clustered on ORDER_ID, so the
    broadcast filter also lets Delta skip files instead of shuffling 155M specimen rows every run.
    """
    _, Window, F, _ = _imports()
    detail = (
        spark.table(config.order_detail_table)
        .filter(F.col("OE_FIELD_MEANING").isin("SPECIMEN TYPE", "BODYSITE") & F.col("ORDER_ID").isNotNull())
    )
    orders = spark.table(config.orders_table).filter(F.col("ORDER_ID").isNotNull())
    if order_ids is not None:
        wanted = _broadcast_keys(order_ids.select(F.col("order_id").cast("double").alias("ORDER_ID")))
        detail = detail.join(wanted, "ORDER_ID", "left_semi")
        orders = orders.join(wanted, "ORDER_ID", "left_semi")
    detail = (
        detail
        .select(
            F.col("ORDER_ID").cast("long").alias("order_id"),
            "OE_FIELD_MEANING",
            "OE_FIELD_VALUE",
            F.when(F.col("OE_FIELD_VALUE") != 0, F.col("OE_FIELD_VALUE").cast("long").cast("string")).alias("_value"),
            "ACTION_SEQUENCE",
            "UPDT_DT_TM",
        )
    )
    pick = Window.partitionBy("order_id", "OE_FIELD_MEANING").orderBy(
        F.col("_value").isNull().asc(),
        F.col("ACTION_SEQUENCE").desc_nulls_last(),
        F.col("UPDT_DT_TM").desc_nulls_last(),
        F.col("OE_FIELD_VALUE").asc_nulls_last(),
    )
    order_specimen = (
        detail.withColumn("_rn", F.row_number().over(pick))
        .filter(F.col("_rn") == 1)
        .groupBy("order_id")
        .agg(
            F.max(F.when(F.col("OE_FIELD_MEANING") == "SPECIMEN TYPE", F.col("_value"))).alias("_od_specimen_code"),
            F.max(F.when(F.col("OE_FIELD_MEANING") == "BODYSITE", F.col("_value"))).alias("_od_body_site_code"),
        )
    )
    code_value = (
        spark.table(config.code_value_table)
        .select(F.col("CODE_VALUE").cast("long").alias("_activity_cd"), F.col("DISPLAY").alias("_display"))
        .groupBy("_activity_cd")
        .agg(F.min("_display").alias("_activity_type"))
    )
    order_activity = (
        orders
        .groupBy(F.col("ORDER_ID").cast("long").alias("order_id"))
        .agg(F.max(F.col("ACTIVITY_TYPE_CD").cast("long")).alias("_activity_cd"))
        .join(code_value, "_activity_cd", "left")
        .select("order_id", "_activity_type")
    )
    return order_specimen, order_activity


def _orderables_default_specimen(spark, config: PipelineConfig, raw):
    """LIMS parents without a code: filled only when every requested TLC shares one non-null default."""
    _, Window, F, _ = _imports()
    master_window = Window.partitionBy(
        F.upper(F.trim("WkgCode")), F.upper(F.trim("TLCCode"))
    ).orderBy(
        F.col("LastUpdatedDT").desc_nulls_last(),
        F.col("ADC_UPDT").desc_nulls_last(),
        F.col("CSpecTypeCode").asc_nulls_last(),
    )
    master = (
        spark.table(config.master_orderable_table)
        .withColumn("_rn", F.row_number().over(master_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.upper(F.trim("WkgCode")).alias("_wkg"),
            F.upper(F.trim("TLCCode")).alias("_tlc"),
            normalize_specimen_code(F.col("CSpecTypeCode")).alias("_default_code"),
        )
    )
    tlcs = (
        raw.filter(F.col("specimen_type_code").isNull() & (F.length(F.trim("tlcs_requested")) > 0))
        .select(
            "source_parent_key",
            F.upper(F.trim("wkg_code")).alias("_wkg"),
            F.explode(F.split(F.col("tlcs_requested"), TLC_SPLIT_PATTERN)).alias("_tlc"),
        )
        .withColumn("_tlc", F.upper(F.trim("_tlc")))
        .filter(F.length("_tlc") > 0)
    )
    return (
        tlcs.join(master, ["_wkg", "_tlc"], "left")
        .groupBy("source_parent_key")
        .agg(
            F.count(F.lit(1)).alias("_n"),
            F.count("_default_code").alias("_n_coded"),
            F.countDistinct("_default_code").alias("_n_codes"),
            F.max("_default_code").alias("_ord_code"),
        )
        .filter(
            (F.col("_n") == F.col("_n_coded")) & (F.col("_n_codes") == 1) & (F.col("_ord_code") != "BLANK")
        )
        .select("source_parent_key", "_ord_code")
    )


def _raw_specimen_stage(spark, config: PipelineConfig, raw):
    _, _, F, _ = _imports()
    raw = raw.withColumn("specimen_type_code", normalize_specimen_code(F.col("specimen_type_code")))
    raw = raw.join(_orderables_default_specimen(spark, config, raw), "source_parent_key", "left")
    raw = raw_specimen_system(raw, specimen_split_keys(spark, config), "LIMSNo", "wkg_code", "specimen_type_code")
    body = normalize_specimen_code(F.col("body_site_code"))
    return (
        raw.withColumn(
            "specimen_type_derivation",
            F.when(F.col("specimen_type_code").isNotNull(), F.lit("source"))
            .when(F.col("_ord_code").isNotNull(), F.lit("orderables_default")),
        )
        .withColumn(
            "specimen_type_source_system",
            F.when(F.col("specimen_type_code").isNotNull(), F.col("specimen_type_source_system"))
            .when(F.col("_ord_code").isNotNull(), F.lit(ORDERABLES_SPECIMEN_SYSTEM)),
        )
        .withColumn("specimen_type_code", F.coalesce(F.col("specimen_type_code"), F.col("_ord_code")))
        .withColumn(
            "body_site_source_system",
            F.when(body.isNotNull(), F.concat(F.lit(RAW_BODY_SITE_SYSTEM), F.col("LIMSNo").cast("string"))),
        )
        .withColumn("body_site_code", body)
        .withColumn("activity_type", F.lit(None).cast("string"))
        .drop("_ord_code")
    )


def _accession_pick(source_stage, name: str, fields, present, leading=()):
    """One member value tuple per accession, kept as a struct so its fields never mix across members.

    Order: has value, `leading`, most members, then the fields and the smallest source accession id.
    `_<name>_count` is the number of distinct non-null tuples among the members.
    """
    _, Window, F, _ = _imports()
    members = source_stage.groupBy("pathology_accession_id", *fields).agg(
        F.count(F.lit(1)).alias("_member_n"),
        F.min("source_accession_id").alias("_min_source"),
    )
    accession = Window.partitionBy("pathology_accession_id")
    ranked = accession.orderBy(
        present.isNotNull().desc(),
        *leading,
        F.col("_member_n").desc(),
        *[F.col(field).asc_nulls_last() for field in fields],
        F.col("_min_source").asc_nulls_last(),
    )
    return (
        members.withColumn("_rn", F.row_number().over(ranked))
        .withColumn(f"_{name}_count", F.sum(present.isNotNull().cast("int")).over(accession))
        .filter(F.col("_rn") == 1)
        .select("pathology_accession_id", F.struct(*fields).alias(f"_{name}"), f"_{name}_count")
    )


# PATH_ACCESSION_ID_DETERMINISTIC_V1 (2026-10-18): new accessions used to be minted with uuid(). uuid() is
# non-deterministic, so Spark marks every shuffle downstream of it INDETERMINATE and, when a worker is lost
# mid-shuffle, aborts the write ("cannot rollback the ResultStage") instead of recomputing the lost blocks.
# Deriving the id from the source accession key makes recomputation give identical ids, so stage retries recover.
# Existing ids are looked up first and kept; derived ids carry UUID version nibble 5, so they can never equal
# one of the version-4 ids minted before this change.
def deterministic_accession_id(source_accession_id):
    """UUID-shaped pathology_accession_id built from sha256 of the (already namespaced) source accession key."""
    _, _, F, _ = _imports()
    digest = F.sha2(F.concat_ws("|", F.lit("pathology_accession_id_v1"), source_accession_id), 256)
    return F.concat_ws(
        "-",
        F.substring(digest, 1, 8),
        F.substring(digest, 9, 4),
        F.concat(F.lit("5"), F.substring(digest, 14, 3)),
        F.concat(F.lit("8"), F.substring(digest, 18, 3)),
        F.substring(digest, 21, 12),
    )


def core_input_scope(spark, config: PipelineConfig, touched_parent_keys):
    """Parent keys and normalized lab numbers covering every member of every group a touched parent is in.

    The groups to rebuild are the touched parents' current groups (their lab numbers in map_pathology, or
    the LabNo inside a LIMS parent key when the parent has left map_pathology) and the groups they were in
    last run (map_pathology_accession_source). Returns (parents[source_parent_key], labs[normalized_lab_no]).
    An empty-string lab number is kept: it is itself a shared group key.

    PATH_EXPANSION_SCOPED_STAGES_V1: `touched_parent_keys` is the run's staged touched table. When it is small enough,
    it and the groups derived from it are broadcast, so the two large tables are filtered as they are read.
    """
    _, _, F, _ = _imports()
    touched = touched_parent_keys.select("source_system", "source_parent_key").dropDuplicates()
    small = touched.count() <= SCOPE_BROADCAST_KEY_LIMIT
    touched_side = F.broadcast(touched) if small else touched
    accession_source = spark.table(f"{config.bronze_schema}.map_pathology_accession_source")
    previous_groups = (
        accession_source.join(touched_side, ["source_system", "source_parent_key"], "inner")
        .select("match_group_key")
        .dropDuplicates()
    )
    # A parent has one match group (measured 2026-11-01: 461M parents, max 1 group each, history rows included),
    # so the group set is no larger than the touched set.
    previous_side = F.broadcast(previous_groups) if small else previous_groups
    previous_members = accession_source.join(previous_side, "match_group_key", "inner").select(
        "source_parent_key", "normalized_lab_no"
    )
    current_members = (
        spark.table(config.map_pathology_table)
        .select(
            F.when(F.col("source_table") == "raw", F.lit("TFC_LIMS")).otherwise(F.lit("CERNER")).alias("source_system"),
            "source_parent_key",
            _normalize_lab_no(F.col("lab_no")).alias("normalized_lab_no"),
        )
        .join(touched_side, ["source_system", "source_parent_key"], "inner")
        .select("source_parent_key", "normalized_lab_no")
    )
    key_lab = F.split(F.col("source_parent_key"), "[|]").getItem(2)
    lims_key_labs = touched.where(F.col("source_parent_key").startswith("raw|")).select(
        "source_parent_key",
        F.when(key_lab == "\u2205", F.lit(None).cast("string")).otherwise(_normalize_lab_no(key_lab)).alias("normalized_lab_no"),
    )
    members = previous_members.unionByName(current_members).unionByName(lims_key_labs)
    parents = members.select("source_parent_key").unionByName(touched.select("source_parent_key")).dropDuplicates()
    labs = members.select("normalized_lab_no").where(F.col("normalized_lab_no").isNotNull()).dropDuplicates()
    return parents, labs


def _scope_lims_sample(sample, scope):
    """Keep LIMS sample rows whose LabNo is a scoped lab number or whose raw parent key is a scoped parent."""
    _, _, F, _ = _imports()
    parents, labs = scope
    keyed = sample.withColumn(
        "_scope_parent_key",
        F.concat_ws(
            "|",
            F.lit("raw"),
            F.coalesce(F.col("LIMSNo").cast("string"), F.lit("\u2205")),
            F.coalesce(F.col("LabNo"), F.lit("\u2205")),
        ),
    ).withColumn("_scope_lab", _normalize_lab_no(F.col("LabNo")))
    lab_hit = labs.select(F.col("normalized_lab_no").alias("_scope_lab"), F.lit(True).alias("_lab_hit"))
    parent_hit = parents.select(F.col("source_parent_key").alias("_scope_parent_key"), F.lit(True).alias("_parent_hit"))
    return (
        keyed.join(_broadcast_keys(lab_hit), "_scope_lab", "left")
        .join(_broadcast_keys(parent_hit), "_scope_parent_key", "left")
        .where(F.coalesce(F.col("_lab_hit"), F.lit(False)) | F.coalesce(F.col("_parent_hit"), F.lit(False)))
        .drop("_scope_parent_key", "_scope_lab", "_lab_hit", "_parent_hit")
    )


def _scope_map_parent_keys(mapped, scope):
    """source_parent_key of every map_pathology parent that has a scoped lab number or is a scoped parent.

    Whole parents are kept (the caller filters map_pathology by these keys) because raw_map and linked aggregate
    per parent.
    """
    _, _, F, _ = _imports()
    parents, labs = scope
    lab_parents = (
        mapped.select("source_parent_key", _normalize_lab_no(F.col("lab_no")).alias("normalized_lab_no"))
        .join(_broadcast_keys(labs), "normalized_lab_no", "inner")
        .select("source_parent_key")
    )
    return lab_parents.unionByName(parents.select("source_parent_key")).dropDuplicates()


@dataclass(frozen=True)
class ScopedInputs:
    """The incremental run's inputs, each staged once to a scratch Delta table (PATH_EXPANSION_SCOPED_STAGES_V1).

    sample:    active LIMS sample rows of the scope (all columns), before the per-(LIMSNo, LabNo) dedup
    mapped:    every map_pathology row of every scoped parent (all columns)
    order_ids: Cerner order ids carried by the scoped map_pathology rows (one column, `order_id` long)
    """

    sample: object
    mapped: object
    order_ids: object


def stage_scoped_inputs(spark, config: PipelineConfig, scope, materialize) -> ScopedInputs:
    """Cut the large inputs down to the scope once, so no later step reads or shuffles the whole tables.

    The rows kept are exactly those PATH_CORE_INPUT_SCOPE_V1 kept (same filters); they are now staged instead of
    being re-derived inside one large query, where Spark planned each reuse as another full scan and shuffle.
    """
    _, _, F, _ = _imports()
    sample = spark.table(config.sample_table).filter(F.expr(_active_filter(spark, config.sample_table)))
    scoped_sample = materialize(_scope_lims_sample(sample, scope), "scoped_sample")

    mapped = spark.table(config.map_pathology_table)
    map_parents = materialize(_scope_map_parent_keys(mapped, scope), "scoped_map_parents")
    scoped_map = materialize(mapped.join(_broadcast_keys(map_parents), "source_parent_key", "left_semi"), "scoped_map")

    order_ids = materialize(
        scoped_map.filter(F.col("source_table") == "linked")
        .select(F.col("order_id").cast("long").alias("order_id"))
        .where(F.col("order_id").isNotNull())
        .dropDuplicates(),
        "scoped_orders",
    )
    return ScopedInputs(sample=scoped_sample, mapped=scoped_map, order_ids=order_ids)


def build_source_stage(spark, config: PipelineConfig, inputs: ScopedInputs | None = None, materialize=None):
    """Build one row per existing source parent plus accession-grain auxiliaries.

    PATH_CORE_INPUT_SCOPE_V1 (2026-10-18): an incremental run passes `inputs` (stage_scoped_inputs), so the LIMS
    sample, map_pathology and Cerner order inputs are already cut down before the deduplication and aggregations.
    run_core still applies its exact match-group filter afterwards, so the scope only has to be a superset.

    PATH_EXPANSION_SCOPED_STAGES_V1 (2026-11-01): with `materialize`, the two frames this builder joins back to
    themselves (the LIMS parents, before the orderables default; the source rows, before the accession-id lookup)
    are staged first. Without staging, Spark planned each self-join as a second copy of the whole input plan.
    """

    _, Window, F, _ = _imports()
    if inputs is not None:
        sample = inputs.sample
    else:
        sample = spark.table(config.sample_table).filter(
            F.expr(_active_filter(spark, config.sample_table))
        )
    sample_window = Window.partitionBy("LIMSNo", "LabNo").orderBy(
        F.col("ADC_UPDT").desc_nulls_last(),
        F.col("SampleDT").desc_nulls_last(),
        F.col("ReportDate").desc_nulls_last(),
        F.col("LegWkgCode").asc_nulls_last(),
    )
    sample = (
        sample.withColumn("_rn", F.row_number().over(sample_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    mapped = inputs.mapped if inputs is not None else spark.table(config.map_pathology_table)
    raw_map = (
        mapped.filter(F.col("source_table") == "raw")
        .groupBy("source_parent_key")
        .agg(
            F.max("LIMSNo").cast("int").alias("_mp_lims_no"),
            F.max("lab_no").alias("_mp_lab_no"),
            F.max("WkgCode").alias("_mp_wkg_code"),
            F.max("PERSON_ID").cast("long").alias("_mp_person_id"),
            F.max("ENCNTR_ID").cast("long").alias("_mp_encounter_id"),
            F.max("MRN").alias("_mp_mrn"),
            F.max("NHS_Number").alias("_mp_nhs"),
            F.max("person_match_status").alias("_mp_person_status"),
            F.max("source_adc_updt").alias("_mp_adc"),
        )
    )

    raw = (
        sample.alias("s")
        .join(
            raw_map.alias("m"),
            (F.col("m._mp_lims_no") == F.col("s.LIMSNo"))
            & (F.col("m._mp_lab_no") == F.col("s.LabNo")),
            "left",
        )
        .select(
            F.lit("TFC_LIMS").alias("source_system"),
            F.concat_ws(
                "|",
                F.lit("raw"),
                F.coalesce(F.col("s.LIMSNo").cast("string"), F.lit("∅")),
                F.coalesce(F.col("s.LabNo"), F.lit("∅")),
            ).alias("source_parent_key"),
            F.col("s.LIMSNo").cast("int").alias("LIMSNo"),
            F.col("s.LabNo").alias("lab_no"),
            F.coalesce(F.col("m._mp_wkg_code"), F.col("s.LegWkgCode")).alias("wkg_code"),
            F.coalesce(F.col("s.SourceCode"), F.col("s.ProcSiteNo").cast("string"), F.col("s.ReqSiteNo").cast("string")).alias("source_site_code"),
            F.col("m._mp_person_id").alias("person_id"),
            F.col("m._mp_encounter_id").alias("encounter_id"),
            F.coalesce(F.col("m._mp_mrn"), F.col("s.MRN")).alias("mrn"),
            F.coalesce(F.col("m._mp_nhs"), F.col("s.NHSNo")).alias("nhs_number"),
            F.coalesce(F.col("m._mp_person_status"), F.lit("unresolved")).alias("person_match_status"),
            F.col("s.RequestDT").alias("request_dt"),
            F.col("s.SampleDT").alias("sample_dt"),
            F.col("s.ReportDate").alias("report_dt"),
            F.col("s.ClinicalDetails").alias("clinical_details"),
            F.col("s.TLCsRequested").alias("tlcs_requested"),
            F.col("s.Conditions").alias("conditions"),
            F.col("s.Reason").alias("reason"),
            F.col("s.UrgentFlag").alias("urgent_flag"),
            F.col("s.BodySiteCode").alias("body_site_code"),
            F.col("s.CSpecTypeCode").alias("specimen_type_code"),
            F.col("s.SpecimenCategory").alias("specimen_category"),
            F.col("s.OrderNo").alias("order_no"),
            F.lit(None).cast("long").alias("order_id"),
            F.lit(None).cast("string").alias("order_mnemonic"),
            F.greatest(F.col("s.ADC_UPDT"), F.col("m._mp_adc")).alias("source_adc_updt"),
        )
    )

    linked = (
        mapped.filter(F.col("source_table") == "linked")
        .groupBy("source_parent_key")
        .agg(
            F.max("lab_no").alias("lab_no"),
            F.max("PERSON_ID").cast("long").alias("person_id"),
            F.max("ENCNTR_ID").cast("long").alias("encounter_id"),
            F.max("MRN").alias("mrn"),
            F.max("NHS_Number").alias("nhs_number"),
            F.max("person_match_status").alias("person_match_status"),
            F.min("request_dt").alias("request_dt"),
            F.min("measurement_datetime").alias("sample_dt"),
            F.max("ReportDate").alias("report_dt"),
            F.max("order_id").cast("long").alias("order_id"),
            F.max("code").alias("order_mnemonic"),
            F.max("source_code").alias("source_site_code"),
            F.max("source_adc_updt").alias("source_adc_updt"),
        )
        .select(
            F.lit("CERNER").alias("source_system"),
            "source_parent_key",
            F.lit(None).cast("int").alias("LIMSNo"),
            "lab_no",
            F.lit(None).cast("string").alias("wkg_code"),
            "source_site_code",
            "person_id",
            "encounter_id",
            "mrn",
            "nhs_number",
            F.lit("native").alias("person_match_status"),
            "request_dt",
            "sample_dt",
            "report_dt",
            F.lit(None).cast("string").alias("clinical_details"),
            F.lit(None).cast("string").alias("tlcs_requested"),
            F.lit(None).cast("string").alias("conditions"),
            F.lit(None).cast("string").alias("reason"),
            F.lit(None).cast("string").alias("urgent_flag"),
            F.lit(None).cast("string").alias("body_site_code"),
            F.lit(None).cast("string").alias("specimen_type_code"),
            F.lit(None).cast("string").alias("specimen_category"),
            F.lit(None).cast("string").alias("order_no"),
            "order_id",
            "order_mnemonic",
            "source_adc_updt",
        )
    )

    # STM_SPECIMEN_TYPE_V1/pipeline: Cerner members take SPECIMEN TYPE / BODYSITE from their order, LIMS members are namespaced.
    order_specimen, order_activity = _cerner_order_specimen(
        spark, config, order_ids=inputs.order_ids if inputs is not None else None
    )
    linked = (
        linked.drop("body_site_code", "specimen_type_code")
        .join(order_specimen, "order_id", "left")
        .join(order_activity, "order_id", "left")
        .withColumn("specimen_type_code", F.col("_od_specimen_code"))
        .withColumn("specimen_type_source_system", F.when(F.col("specimen_type_code").isNotNull(), F.lit(CERNER_SPECIMEN_SYSTEM)))
        .withColumn("specimen_type_derivation", F.when(F.col("specimen_type_code").isNotNull(), F.lit("source")))
        .withColumn("body_site_code", F.col("_od_body_site_code"))
        .withColumn("body_site_source_system", F.when(F.col("body_site_code").isNotNull(), F.lit(CERNER_BODY_SITE_SYSTEM)))
        .withColumn("activity_type", F.col("_activity_type"))
        .drop("_od_specimen_code", "_od_body_site_code", "_activity_type")
    )
    if materialize is not None:
        # _raw_specimen_stage joins `raw` to an aggregate of itself (the orderables default).
        raw = materialize(raw, "raw_parents")
    raw = _raw_specimen_stage(spark, config, raw)
    source = raw.unionByName(linked)
    source = source.withColumn("normalized_lab_no", _normalize_lab_no(F.col("lab_no")))
    source = source.withColumn(
        "source_accession_id",
        F.when(
            F.col("source_system") == "CERNER",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.lit("CERNER_ORDER"),
                    F.coalesce(F.col("order_id").cast("string"), F.col("source_parent_key")),
                ),
                256,
            ),
        ).otherwise(
            F.sha2(
                F.concat_ws("|", F.lit("TFC_LIMS"), F.col("source_parent_key")),
                256,
            )
        ),
    )
    source = source.withColumn(
        "match_group_key",
        F.sha2(
            F.concat_ws(
                "|",
                F.lit("pathology_match_group_v1"),
                F.coalesce(F.col("normalized_lab_no"), F.col("source_accession_id")),
            ),
            256,
        ),
    )
    source = source.withColumn(
        "person_projection_status",
        F.when(
            F.col("person_id").isNotNull()
            & ~F.lower(F.coalesce(F.col("person_match_status"), F.lit(""))).isin(
                "conflict", "ambiguous", "unresolved"
            ),
            F.lit("eligible"),
        )
        .when(F.lower(F.col("person_match_status")) == "conflict", F.lit("conflicting"))
        .otherwise(F.lit("unresolved")),
    )

    if materialize is not None:
        # The accession-id lookup below joins `source` to its own distinct ids.
        source = materialize(source, "source_parents")
    source_ids = source.select("source_accession_id").distinct()

    accession_source_table = f"{config.bronze_schema}.map_pathology_accession_source"
    existing = None
    if table_exists(spark, accession_source_table):
        current_sources = spark.table(accession_source_table).filter(F.col("is_current") == True)
        if inputs is not None:
            # Only this run's source accessions need their existing id; without this the incremental run
            # aggregated all 458M current rows. The min() per id is unchanged for every id kept.
            current_sources = current_sources.join(_broadcast_keys(source_ids), "source_accession_id", "left_semi")
        existing = current_sources.groupBy("source_accession_id").agg(
            F.min("pathology_accession_id").alias("_existing_accession_id")
        )
    if existing is not None:
        source_ids = source_ids.join(existing, "source_accession_id", "left")
    else:
        source_ids = source_ids.withColumn("_existing_accession_id", F.lit(None).cast("string"))
    source_ids = source_ids.withColumn(
        "pathology_accession_id",
        F.coalesce(F.col("_existing_accession_id"), deterministic_accession_id(F.col("source_accession_id"))),
    ).select("source_accession_id", "pathology_accession_id")
    return source.join(source_ids, "source_accession_id", "inner")


# PATH_AUTO_MERGE_V1: the code-defined LIMS <-> Cerner accession merge rule (no approval table, no flag).
AUTO_MERGE_RULE_ID = "lab_no_date_star_v1"
AUTO_MERGE_RULE_VERSION = "1"
# 99.98% of identifier-agreeing star candidates are 0 or 1 day apart (prod, 2026-10-17); wider gaps stay proposed.
AUTO_MERGE_MAX_DAY_DIFFERENCE = 1


def build_link_candidates(spark, source_stage, config: PipelineConfig):
    """Generate bounded raw↔Cerner candidates and the rule-decided merges (PATH_AUTO_MERGE_V1)."""

    _, Window, F, _ = _imports()
    grouped = source_stage.groupBy("source_accession_id", "source_system", "pathology_accession_id").agg(
        F.first("normalized_lab_no", ignorenulls=True).alias("normalized_lab_no"),
        F.first("source_site_code", ignorenulls=True).alias("source_site_code"),
        F.first("wkg_code", ignorenulls=True).alias("wkg_code"),
        F.first("person_id", ignorenulls=True).alias("person_id"),
        F.first("person_projection_status", ignorenulls=True).alias("person_projection_status"),
        F.min("request_dt").alias("request_dt"),
        F.min("sample_dt").alias("sample_dt"),
        F.max("report_dt").alias("report_dt"),
        F.first("match_group_key", ignorenulls=True).alias("match_group_key"),
        F.countDistinct("normalized_lab_no").alias("lab_number_count"),  # PATH_AUTO_MERGE_V1
        F.countDistinct("person_id").alias("person_count"),
    ).withColumn("match_dt", _source_date())

    raw = grouped.filter(F.col("source_system") == "TFC_LIMS").alias("r")
    linked = grouped.filter(F.col("source_system") == "CERNER").alias("l")
    candidates = raw.join(
        linked,
        (F.col("r.normalized_lab_no") == F.col("l.normalized_lab_no"))
        & F.col("r.normalized_lab_no").isNotNull()
        & (F.abs(F.datediff(F.col("r.match_dt"), F.col("l.match_dt"))) <= 7),
        "inner",
    ).select(
        F.col("r.source_accession_id").alias("left_source_accession_id"),
        F.col("l.source_accession_id").alias("right_source_accession_id"),
        F.col("r.pathology_accession_id").alias("left_pathology_accession_id"),
        F.col("l.pathology_accession_id").alias("right_pathology_accession_id"),
        F.col("r.match_group_key").alias("match_group_key"),
        F.abs(F.datediff(F.col("r.match_dt"), F.col("l.match_dt"))).cast("int").alias("day_difference"),
        (
            F.col("r.person_id").isNotNull()
            & F.col("l.person_id").isNotNull()
            & (F.col("r.person_id") == F.col("l.person_id"))
        ).alias("identifier_agreement"),
        (
            F.col("r.person_id").isNotNull()
            & F.col("l.person_id").isNotNull()
            & (F.col("r.person_id") != F.col("l.person_id"))
        ).alias("identifier_conflict"),
        F.col("r.source_site_code").alias("raw_site"),
        F.col("l.source_site_code").alias("linked_site"),
        F.col("r.wkg_code").alias("raw_wkg_code"),
        F.col("r.normalized_lab_no").alias("normalized_lab_no"),
        # PATH_AUTO_MERGE_V1: only single-lab, single-patient source accessions may merge.
        ((F.col("r.lab_number_count") == 1) & (F.col("l.lab_number_count") == 1)
         & (F.col("r.person_count") <= 1) & (F.col("l.person_count") <= 1)).alias("_single_sample_pair"),
    )
    left_counts = candidates.groupBy("left_source_accession_id").count().withColumnRenamed("count", "left_candidate_count")
    right_counts = candidates.groupBy("right_source_accession_id").count().withColumnRenamed("count", "right_candidate_count")
    candidates = candidates.join(left_counts, "left_source_accession_id").join(right_counts, "right_source_accession_id")

    # PATH_AUTO_MERGE_V1: a candidate merges when its Cerner order (right side) matches only this LIMS
    # accession, both sides are a single sample (one lab number, at most one patient), the two sides name the
    # same person, nothing conflicts and the dates are close. The LIMS side may carry many candidates: those are
    # the other orders of the same sample, and they all merge into it.
    can_merge = (
        (F.col("right_candidate_count") == 1)
        & F.col("_single_sample_pair")
        & F.col("identifier_agreement")
        & ~F.col("identifier_conflict")
        & (F.col("day_difference") <= F.lit(AUTO_MERGE_MAX_DAY_DIFFERENCE))
    )

    # The candidate-generation rule is unchanged; its id and version are hashed into link_candidate_id, so they
    # stay as they were and the merge rule is recorded in the evidence instead.
    rule_id = "lab_no_date_candidate_v1"
    rule_version = "1"
    candidates = (
        candidates.withColumn(
            "candidate_status",
            F.when(F.col("identifier_conflict"), F.lit("conflicted"))
            .when(can_merge, F.lit("merged"))
            .otherwise(F.lit("proposed")),
        )
        .withColumn("candidate_rule_id", F.lit(rule_id))
        .withColumn("rule_version", F.lit(rule_version))
        .withColumn(
            "confidence",
            F.when(F.col("identifier_agreement"), F.lit(1.0))
            .when(F.col("identifier_conflict"), F.lit(0.0))
            .otherwise(F.lit(0.8)),
        )
        .withColumn(
            "link_candidate_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.lit("pathology_link_candidate"),
                    F.col("left_source_accession_id"),
                    F.col("right_source_accession_id"),
                    F.col("candidate_rule_id"),
                    F.col("rule_version"),
                ),
                256,
            ),
        )
        .withColumn(
            "evidence_json",
            F.to_json(
                F.struct(
                    "normalized_lab_no",
                    "day_difference",
                    "identifier_agreement",
                    "identifier_conflict",
                    "raw_site",
                    "linked_site",
                    "raw_wkg_code",
                    "left_candidate_count",
                    "right_candidate_count",
                    F.when(F.col("candidate_status") == "merged", F.lit(AUTO_MERGE_RULE_ID)).alias("merge_rule_id"),
                    F.when(F.col("candidate_status") == "merged", F.lit(AUTO_MERGE_RULE_VERSION)).alias("merge_rule_version"),
                )
            ),
        )
    )

    # The merge map: every member of a merged star points at the LIMS (left) accession. Each Cerner order has
    # exactly one merged candidate (right_candidate_count = 1), so a member never gets two survivors; the LIMS
    # accession maps to itself, which marks its own source rows as confirmed.
    merged = candidates.filter(F.col("candidate_status") == "merged")
    members = (
        merged.select(
            F.col("left_pathology_accession_id").alias("member_id"),
            F.col("left_pathology_accession_id").alias("survivor_id"),
        )
        .unionByName(
            merged.select(
                F.col("right_pathology_accession_id").alias("member_id"),
                F.col("left_pathology_accession_id").alias("survivor_id"),
            )
        )
        .dropDuplicates(["member_id"])
    )
    # One evidence document per star - the smallest of its pairs' evidence - shared by every member. Once merged,
    # all members carry the survivor's id, so per-member evidence would be picked arbitrarily on the next run;
    # a per-star choice gives the same link evidence on every run. Each pair's own evidence stays on its candidate.
    star_evidence = merged.groupBy(F.col("left_pathology_accession_id").alias("_star_id")).agg(
        F.min("evidence_json").alias("merge_evidence_json")
    )
    merge_map = members.join(star_evidence, members.survivor_id == star_evidence._star_id, "inner").select(
        "member_id",
        "survivor_id",
        F.lit(AUTO_MERGE_RULE_ID).alias("merge_rule_id"),
        "merge_evidence_json",
    )
    return candidates, merge_map


def apply_merge_map(source_stage, merge_map):
    _, _, F, _ = _imports()
    joined = source_stage.alias("s").join(
        merge_map.alias("m"),
        F.col("s.pathology_accession_id") == F.col("m.member_id"),
        "left",
    )
    mapped = joined.select(
        *[
            F.col(f"s.`{column}`").alias(column)
            for column in source_stage.columns
            if column != "pathology_accession_id"
        ],
        F.coalesce(
            F.col("m.survivor_id"), F.col("s.pathology_accession_id")
        ).alias("pathology_accession_id"),
        F.col("s.pathology_accession_id").alias("_old_pathology_accession_id"),
        F.when(F.col("m.survivor_id").isNotNull(), F.lit("confirmed"))
        .otherwise(F.lit("source_local"))
        .alias("link_status"),
        F.col("m.merge_rule_id").alias("link_rule_id"),
        F.when(F.col("m.survivor_id").isNotNull(), F.lit(1.0))
        .otherwise(F.lit(None).cast("double"))
        .alias("link_confidence"),
        F.col("m.merge_evidence_json").alias("link_evidence_json"),
    )
    aliases = (
        merge_map.filter(F.col("member_id") != F.col("survivor_id"))
        .select(
            F.col("member_id").alias("retired_pathology_accession_id"),
            F.col("survivor_id").alias("survivor_pathology_accession_id"),
            "merge_rule_id",
            "merge_evidence_json",
        )
        .withColumn("merged_at", F.current_timestamp())
    )
    return mapped, aliases


def build_accession_source_rows(source_stage):
    _, _, F, _ = _imports()
    return source_stage.select(
        "source_accession_id",
        "pathology_accession_id",
        "source_system",
        "source_parent_key",
        "LIMSNo",
        "lab_no",
        "normalized_lab_no",
        "wkg_code",
        "source_site_code",
        "person_id",
        "encounter_id",
        "mrn",
        "nhs_number",
        "person_match_status",
        "person_projection_status",
        "request_dt",
        "sample_dt",
        "report_dt",
        "order_id",
        "order_mnemonic",
        # STM_SPECIMEN_TYPE_V1/pipeline: per-member specimen / body-site evidence and the Cerner activity type.
        "specimen_type_source_system",
        "specimen_type_code",
        "specimen_type_derivation",
        "body_site_source_system",
        "body_site_code",
        "activity_type",
        F.coalesce(F.col("link_status"), F.lit("source_local")).alias("link_status"),
        "link_rule_id",
        "link_confidence",
        "link_evidence_json",
        "match_group_key",
        F.lit(True).alias("is_current"),
    )


def build_accession_rows(spark, source_stage, config: PipelineConfig):
    _, _, F, _ = _imports()

    def local(column):
        # TZ_LOCAL_V1/pathology: Millennium members are UTC instants; TFC LIMS members are already Europe/London.
        return F.when(F.col("source_system") == "CERNER", F.from_utc_timestamp(F.col(column), "Europe/London")).otherwise(F.col(column))

    eligible = F.when(F.col("person_projection_status") == "eligible", F.col("person_id"))
    grouped = source_stage.groupBy("pathology_accession_id").agg(
        F.min("source_accession_id").alias("primary_source_accession_id"),
        F.countDistinct(eligible).alias("_eligible_person_count"),
        F.max(eligible).alias("_eligible_person_id"),
        F.countDistinct("normalized_lab_no").alias("_lab_count"),
        F.first("normalized_lab_no", ignorenulls=True).alias("normalized_lab_no"),
        F.min("request_dt").alias("request_dt"),
        F.min("sample_dt").alias("sample_dt"),
        F.max("report_dt").alias("report_dt"),
        F.min(local("request_dt")).alias("request_dt_local"),
        F.min(local("sample_dt")).alias("sample_dt_local"),
        F.max(local("report_dt")).alias("report_dt_local"),
        F.first("clinical_details", ignorenulls=True).alias("clinical_details"),
        F.first("tlcs_requested", ignorenulls=True).alias("tlcs_requested"),
        F.first("conditions", ignorenulls=True).alias("conditions"),
        F.first("reason", ignorenulls=True).alias("reason"),
        F.first("urgent_flag", ignorenulls=True).alias("urgent_flag"),
        F.first("source_site_code", ignorenulls=True).alias("source_site_code"),
        F.max(F.when(F.col("link_status") == "confirmed", F.lit(1)).otherwise(F.lit(0))).alias("_has_confirmed_link"),
        F.max(F.when(F.col("person_projection_status") == "conflicting", F.lit(1)).otherwise(F.lit(0))).alias("_has_conflict"),
    )
    # STM_SPECIMEN_TYPE_V1/pipeline: specimen type, body site and the discipline inputs come from one member each (a struct),
    # picked by majority with a deterministic tie-break, never from independent F.first calls.
    specimen_pick = _accession_pick(
        source_stage,
        "specimen",
        ("specimen_type_source_system", "specimen_type_code", "specimen_type_derivation"),
        F.col("specimen_type_code"),
        leading=(F.when(F.col("specimen_type_derivation") == "orderables_default", 1).otherwise(0).asc(),),
    )
    body_pick = _accession_pick(
        source_stage, "body", ("body_site_source_system", "body_site_code"), F.col("body_site_code")
    )
    discipline_pick = _accession_pick(
        source_stage, "discipline", ("wkg_code", "activity_type"), F.coalesce(F.col("wkg_code"), F.col("activity_type"))
    )
    grouped = (
        grouped.join(specimen_pick, "pathology_accession_id", "left")
        .join(body_pick, "pathology_accession_id", "left")
        .join(discipline_pick, "pathology_accession_id", "left")
        .withColumn("specimen_type_source_system", F.col("_specimen.specimen_type_source_system"))
        .withColumn("specimen_type_code", F.col("_specimen.specimen_type_code"))
        .withColumn("specimen_type_derivation", F.col("_specimen.specimen_type_derivation"))
        .withColumn("specimen_type_member_count", F.coalesce(F.col("_specimen_count"), F.lit(0)))
        .withColumn("body_site_source_system", F.col("_body.body_site_source_system"))
        .withColumn("body_site_code", F.col("_body.body_site_code"))
    )
    wkg = F.upper(F.trim(F.col("_discipline.wkg_code")))
    activity = F.trim(F.col("_discipline.activity_type"))
    series = F.regexp_extract(F.col("normalized_lab_no"), "[A-Z]", 0)
    discipline_rule = (
        F.when(series == "S", F.lit("series:S")).when(series == "N", F.lit("series:N")).when(series == "E", F.lit("series:E"))
    )
    discipline = F.when(series == "S", "cellular_pathology").when(series == "N", "cytology").when(series == "E", "sihmds")
    for rule_id, rule_input, rule_values, rule_discipline in DISCIPLINE_RULES:
        rule_match = (wkg if rule_input == "wkg" else activity).isin(*rule_values)
        discipline_rule = discipline_rule.when(rule_match, F.lit(rule_id))
        discipline = discipline.when(rule_match, F.lit(rule_discipline))
    grouped = (
        grouped.withColumn("lab_series", F.when(series == "", F.lit("UNKNOWN")).otherwise(series))
        .withColumn(
            "lab_series_desc",
            F.when(series == "S", "histopathology")
            .when(series == "N", "cytology")
            .when(series == "E", "SIHMDS")
            .when(series == "", "unknown")
            .otherwise("other"),
        )
        .withColumn("discipline", discipline.otherwise("other"))
        .withColumn(
            "discipline_rule_id",
            F.concat_ws(":", F.lit(DISCIPLINE_RULE_VERSION), discipline_rule.otherwise(F.lit("default"))),
        )
        .withColumn(
            "person_resolution_status",
            F.when(F.col("_has_conflict") == 1, "conflicting")
            .when(F.col("_eligible_person_count") == 1, "eligible")
            .otherwise("unresolved"),
        )
        .withColumn(
            "canonical_person_id",
            F.when(F.col("person_resolution_status") == "eligible", F.col("_eligible_person_id")),
        )
        .withColumn(
            "canonical_accession_status",
            F.when(F.col("_has_conflict") == 1, "ambiguous")
            .when(F.col("_has_confirmed_link") == 1, "active")
            .otherwise("unlinked"),
        )
        .withColumn("lifecycle_status", F.lit("active"))
        .withColumn("match_rule_version", F.lit("accession_match_v1"))
        .withColumn("research_qi_only", F.lit(True))
        .withColumn("body_site_snomed_code", F.lit(None).cast("string"))
    )
    # STM_SPECIMEN_TYPE_V1/pipeline: best-effort SNOMED from map_pathology_specimen_type, with its provenance.
    grouped = join_specimen_map(grouped, spark, config).withColumn("specimen_type_display", F.col("_map_display"))
    existing_table = f"{config.bronze_schema}.map_pathology_accession"
    if table_exists(spark, existing_table):
        existing = spark.table(existing_table).select(
            "pathology_accession_id", "created_at", "retired_at"
        )
        grouped = grouped.join(existing, "pathology_accession_id", "left")
    else:
        grouped = grouped.withColumn("created_at", F.lit(None).cast("timestamp")).withColumn("retired_at", F.lit(None).cast("timestamp"))
    return grouped.withColumn("created_at", F.coalesce(F.col("created_at"), F.current_timestamp()))


# ---- COREFIX_20261124 WS5: requested tests take a governed concept from the pathology test map ------------------------
# A requested test (an order or a TFC test-list code) is not a result, so the test map (keyed by order/test code AND
# result description) gives an order a concept only where that is unambiguous:
#   path_order_self_key_v1       the map has a key whose description is the order code itself (the order's own row);
#   path_order_single_member_v1  every mapped result key under the order code carries the same concept (a
#                                single-analyte order).
# Panels whose results map to different analytes get mapping_status 'ambiguous' (no single concept); order codes
# with no mapped result key get 'unmapped'. TFC rows keep the
# master-orderable SNOMED where it exists and take the map only where it does not. SNOMED code only when the concept
# is a SNOMED concept, LOINC code only when it is LOINC. Cerner test_description is the order catalogue description.
ORDER_RULE_SELF, ORDER_RULE_SINGLE = "path_order_self_key_v1", "path_order_single_member_v1"
_ORDER_MAPPED_TIERS = ("curated", "auto_high", "auto_low")


def _order_concepts(spark, config: PipelineConfig, code_system):
    """One row per order code of `code_system` that has any mapped result key: _oc_code, _oc_cid, _oc_snomed,
    _oc_loinc, _oc_rule (the two rules above; the self row wins). _oc_cid is NULL for a panel (members map to
    different concepts), so a caller can tell a panel from an order code the map does not know."""
    _, _, F, _ = _imports()
    tm = (spark.table(config.test_concept_map_table)
          .where((F.col("code_system") == code_system) & F.col("confidence_tier").isin(*_ORDER_MAPPED_TIERS)
                 & F.col("measurement_concept_id").isNotNull())
          .select(F.trim(F.col("code")).alias("_oc_code"), F.trim(F.col("description")).alias("_oc_desc"),
                  F.col("measurement_concept_id").cast("long").alias("_oc_cid")))
    self_rows = (tm.where(F.lower("_oc_desc") == F.lower("_oc_code")).groupBy("_oc_code")
                 .agg(F.min("_oc_cid").alias("_self_cid"), F.countDistinct("_oc_cid").alias("_self_n")))
    members = tm.groupBy("_oc_code").agg(F.min("_oc_cid").alias("_one_cid"), F.countDistinct("_oc_cid").alias("_n"))
    picked = (members.join(self_rows, "_oc_code", "left")
              .select("_oc_code",
                      F.when(F.col("_self_n") == 1, F.col("_self_cid"))
                       .when(F.col("_n") == 1, F.col("_one_cid")).alias("_oc_cid"),
                      F.when(F.col("_self_n") == 1, F.lit(ORDER_RULE_SELF))
                       .when(F.col("_n") == 1, F.lit(ORDER_RULE_SINGLE)).alias("_oc_rule")))
    concept = spark.table(config.omop_concept_table).select(
        F.col("concept_id").cast("long").alias("_oc_cid"), F.col("vocabulary_id").alias("_oc_vocab"),
        F.col("concept_code").alias("_oc_ccode"))
    return (picked.join(concept, "_oc_cid", "left")
            .select("_oc_code", "_oc_cid", "_oc_rule",
                    F.when(F.col("_oc_vocab") == "SNOMED", F.col("_oc_ccode")).alias("_oc_snomed"),
                    F.when(F.col("_oc_vocab") == "LOINC", F.col("_oc_ccode")).alias("_oc_loinc")))


def _requested_test_governed(spark, raw, linked, config: PipelineConfig):
    """(raw, linked) requested-test frames with governed concepts filled (see the section header) and the Cerner
    catalogue description. Columns and keys are unchanged."""
    _, _, F, _ = _imports()
    cerner = _order_concepts(spark, config, "CERNER_TESTCODE")
    linked = (linked.join(cerner, F.trim(F.col("order_mnemonic")) == F.col("_oc_code"), "left")
              .withColumn("test_omop_concept_id", F.col("_oc_cid"))
              .withColumn("test_snomed_code", F.col("_oc_snomed"))
              .withColumn("test_loinc_code", F.col("_oc_loinc"))
              .withColumn("mapping_status", F.when(F.col("_oc_cid").isNotNull(), F.lit("mapped"))
                          .when(F.col("_oc_code").isNotNull(), F.lit("ambiguous"))
                          .otherwise(F.lit("unmapped")))
              .withColumn("mapping_rule_id", F.col("_oc_rule"))
              .drop("_oc_code", "_oc_cid", "_oc_rule", "_oc_snomed", "_oc_loinc"))
    orders = (spark.table(config.orders_table).select(F.col("ORDER_ID").cast("long").alias("_cat_order"),
                                                      F.col("CATALOG_CD").cast("long").alias("_cat_cd"))
              .join(linked.select(F.col("order_id").cast("long").alias("_cat_order")).distinct(), "_cat_order", "left_semi")
              .dropDuplicates(["_cat_order"]))
    catalog = (spark.table(config.order_catalog_table)
               .select(F.col("CATALOG_CD").cast("long").alias("_cat_cd"), F.trim(F.col("DESCRIPTION")).alias("_cat_desc"))
               .where(F.col("_cat_desc").isNotNull() & (F.col("_cat_desc") != "")).dropDuplicates(["_cat_cd"]))
    linked = (linked.join(orders.join(catalog, "_cat_cd", "left"),
                          F.col("order_id").cast("long") == F.col("_cat_order"), "left")
              .withColumn("test_description", F.coalesce(F.col("_cat_desc"), F.col("order_mnemonic")))
              .drop("_cat_order", "_cat_cd", "_cat_desc"))
    tfc = _order_concepts(spark, config, "TFC")
    raw_has_own = F.col("test_omop_concept_id").isNotNull() | F.col("test_snomed_code").isNotNull()
    raw = (raw.join(tfc, F.upper(F.trim(F.col("tlc_code"))) == F.upper(F.col("_oc_code")), "left")
           .withColumn("_use_map", ~raw_has_own & F.col("_oc_cid").isNotNull())
           .withColumn("test_omop_concept_id", F.when(F.col("_use_map"), F.col("_oc_cid")).otherwise(F.col("test_omop_concept_id")))
           .withColumn("test_snomed_code", F.when(F.col("_use_map"), F.col("_oc_snomed")).otherwise(F.col("test_snomed_code")))
           .withColumn("test_loinc_code", F.when(F.col("_use_map"), F.col("_oc_loinc")).otherwise(F.col("test_loinc_code")))
           .withColumn("mapping_status", F.when(F.col("_use_map"), F.lit("mapped")).otherwise(F.col("mapping_status")))
           .withColumn("mapping_rule_id", F.when(F.col("_use_map"), F.col("_oc_rule")).otherwise(F.col("mapping_rule_id")))
           .drop("_use_map", "_oc_code", "_oc_cid", "_oc_rule", "_oc_snomed", "_oc_loinc"))
    return raw, linked


def build_requested_test_rows(spark, source_stage, config: PipelineConfig):
    _, Window, F, _ = _imports()
    raw = (
        source_stage.filter(
            (F.col("source_system") == "TFC_LIMS")
            & F.col("tlcs_requested").isNotNull()
            & (F.length(F.trim("tlcs_requested")) > 0)
        )
        .select(
            "pathology_accession_id",
            "source_accession_id",
            "source_parent_key",
            "wkg_code",
            F.posexplode(
                F.split(F.col("tlcs_requested"), r"\s*(?:[,;|]|\r?\n|\t)\s*")
            ).alias("request_ordinal", "raw_request_text"),
        )
        .filter(F.length(F.trim("raw_request_text")) > 0)
        .withColumn("tlc_code_normalized", F.upper(F.trim("raw_request_text")))
    )
    master = spark.table(config.master_orderable_table)
    master_window = Window.partitionBy(
        F.upper(F.trim("WkgCode")), F.upper(F.trim("TLCCode"))
    ).orderBy(F.col("LastUpdatedDT").desc_nulls_last(), F.col("ADC_UPDT").desc_nulls_last())
    master = (
        master.withColumn("_rn", F.row_number().over(master_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            F.upper(F.trim("WkgCode")).alias("_wkg"),
            F.upper(F.trim("TLCCode")).alias("_tlc"),
            F.col("TLCCode").alias("_tlc_code"),
            F.coalesce("TLCDesc_Full", "TLCDesc_WP", "EPRDisplayName").alias("_test_description"),
            F.col("SnomedCTCode").cast("string").alias("_snomed_code"),
            F.col("NLMC_ID").cast("string").alias("_nlmc_id"),
        )
    )
    raw = raw.join(
        master,
        (F.upper(F.trim(raw.wkg_code)) == master._wkg)
        & (raw.tlc_code_normalized == master._tlc),
        "left",
    )
    concepts = (
        spark.table(config.omop_concept_table)
        .filter(F.col("vocabulary_id") == "SNOMED")
        .select(F.col("concept_code").alias("_concept_code"), F.col("concept_id").cast("long").alias("_omop_concept_id"))
    )
    raw = raw.join(concepts, raw._snomed_code == concepts._concept_code, "left")
    raw = (
        raw.withColumn("source_system", F.lit("TFC_LIMS"))
        .withColumn("requested_test_occurrence_id", F.sha2(F.concat_ws("|", F.lit("raw_request"), "source_parent_key", F.col("request_ordinal"), "raw_request_text"), 256))
        .withColumn("tlc_code", F.coalesce("_tlc_code", "raw_request_text"))
        .withColumn("order_id", F.lit(None).cast("long"))
        .withColumn("order_mnemonic", F.lit(None).cast("string"))
        .withColumn("test_description", F.col("_test_description"))
        .withColumn("test_snomed_code", F.col("_snomed_code"))
        .withColumn("test_loinc_code", F.lit(None).cast("string"))
        .withColumn("test_omop_concept_id", F.col("_omop_concept_id"))
        .withColumn("mapping_status", F.when(F.col("_tlc_code").isNotNull(), "mapped").otherwise("unmapped"))
        .withColumn("mapping_rule_id", F.when(F.col("_tlc_code").isNotNull(), "path_master_orderables_exact_v1"))
    )

    linked = (
        source_stage.filter(
            (F.col("source_system") == "CERNER") & F.col("order_id").isNotNull()
        )
        .select(
            "pathology_accession_id",
            "source_accession_id",
            "order_id",
            "order_mnemonic",
        )
        .dropDuplicates(["source_accession_id", "order_id"])
        .withColumn("source_system", F.lit("CERNER"))
        .withColumn("request_ordinal", F.lit(0))
        .withColumn("raw_request_text", F.col("order_mnemonic"))
        .withColumn("wkg_code", F.lit(None).cast("string"))
        .withColumn("tlc_code", F.lit(None).cast("string"))
        .withColumn("requested_test_occurrence_id", F.sha2(F.concat_ws("|", F.lit("linked_order"), F.col("order_id")), 256))
        .withColumn("test_description", F.col("order_mnemonic"))
        .withColumn("test_snomed_code", F.lit(None).cast("string"))
        .withColumn("test_loinc_code", F.lit(None).cast("string"))
        .withColumn("test_omop_concept_id", F.lit(None).cast("long"))
        .withColumn("mapping_status", F.lit("unmapped"))
        .withColumn("mapping_rule_id", F.lit(None).cast("string"))
    )
    # COREFIX_20261124 WS5: governed concepts for requested tests and the Cerner catalogue description.
    raw, linked = _requested_test_governed(spark, raw, linked, config)
    combined = raw.select(*[c.name for c in contract("map_pathology_requested_test").columns if c.name not in {"canonical_requested_test_id", "source_payload_hash", "contract_version", "ADC_UPDT"} and c.name in raw.columns]).unionByName(
        linked.select(*[c.name for c in contract("map_pathology_requested_test").columns if c.name not in {"canonical_requested_test_id", "source_payload_hash", "contract_version", "ADC_UPDT"} and c.name in linked.columns]),
        allowMissingColumns=True,
    )
    return combined.withColumn(
        "canonical_requested_test_id",
        F.sha2(
            F.concat_ws(
                "|",
                F.lit("canonical_requested_test"),
                "pathology_accession_id",
                F.coalesce(
                    F.col("test_omop_concept_id").cast("string"),
                    "test_snomed_code",
                    "tlc_code",
                    "order_mnemonic",
                    "raw_request_text",
                ),
            ),
            256,
        ),
    )


def build_report_rows(spark, source_stage, config: PipelineConfig, mapped=None):
    """Report rows of the source stage's parents. `mapped` (PATH_EXPANSION_SCOPED_STAGES_V1) is map_pathology
    already filtered to those parents; it defaults to the whole table, and the inner join below gives the same rows."""
    _, Window, F, _ = _imports()
    source_map = source_stage.select(
        "source_system", "source_parent_key", "source_accession_id", "pathology_accession_id"
    ).dropDuplicates(["source_system", "source_parent_key"])
    mapped = mapped if mapped is not None else spark.table(config.map_pathology_table)
    mapped_source = mapped.withColumn(
        "_source_system",
        F.when(F.col("source_table") == "raw", F.lit("TFC_LIMS")).otherwise(
            F.lit("CERNER")
        ),
    )
    mapped = (
        mapped_source.alias("mp")
        .join(
            source_map.alias("sm"),
            (F.col("mp._source_system") == F.col("sm.source_system"))
            & (F.col("mp.source_parent_key") == F.col("sm.source_parent_key")),
            "inner",
        )
        .select(
            "mp.*",
            F.col("sm.source_accession_id").alias("source_accession_id"),
            F.col("sm.pathology_accession_id").alias("pathology_accession_id"),
        )
        .drop("_source_system")
    )
    report_haystack = F.lower(
        F.concat_ws(
            " ",
            F.coalesce(F.col("code").cast("string"), F.lit("")),
            F.coalesce(F.col("report_section").cast("string"), F.lit("")),
            F.coalesce(F.col("description").cast("string"), F.lit("")),
            F.coalesce(F.substring(F.col("value_source_value").cast("string"), 1, 500), F.lit("")),
        )
    )
    report_role = (
        F.when(report_haystack.rlike(r"immunophenotyp|flow cytometr"), "immunophenotyping")
        .when(report_haystack.rlike(r"cytogen|karyotyp|\\bfish\\b|iscn"), "cytogenetics")
        .when(report_haystack.rlike(r"molecular|\\bngs\\b|sequenc|mutation|variant|bcr.?abl|pml.?rara"), "molecular")
        .when(report_haystack.rlike(r"morpholog|bone marrow aspirate|trephine"), "morphology")
        .when(report_haystack.rlike(r"histolog|histopath|resection|biopsy"), "histology")
        .when(report_haystack.rlike(r"cytolog|smear"), "cytology")
        .when(report_haystack.rlike(r"micro|culture|suscept|organism|no growth"), "microbiology")
        .when(report_haystack.rlike(r"technical|method|target genes|genes covered|limitations"), "technical")
        .when(report_haystack.rlike(r"administrative|specimen received|test cancelled|referred"), "administrative")
        .otherwise("unknown")
    )
    lifecycle_haystack = F.lower(
        F.concat_ws(
            " ",
            F.coalesce(F.col("result_status").cast("string"), F.lit("")),
            F.coalesce(F.substring(F.col("value_source_value").cast("string"), 1, 1000), F.lit("")),
        )
    )
    authentic = F.lower(F.trim(F.coalesce(F.col("authentic_flag").cast("string"), F.lit(""))))
    lifecycle = (
        F.when(
            authentic.isin("0", "false")
            | lifecycle_haystack.rlike(r"entered in error|report withdrawn|result withdrawn"),
            "entered_in_error",
        )
        .when(lifecycle_haystack.rlike(r"\\bcancelled|canceled|not processed"), "cancelled")
        .when(lifecycle_haystack.rlike(r"\\bcorrected|correction"), "corrected")
        .when(lifecycle_haystack.rlike(r"\\bamended|supplementary|addendum"), "amended")
        .when(lifecycle_haystack.rlike(r"\\bprelim"), "preliminary")
        .when(lifecycle_haystack.rlike(r"\\bfinal|authorised|authorized|verified"), "final")
        .otherwise("unknown")
    )
    reports = (
        mapped.withColumn("report_role", report_role)
        .filter(
            F.col("value_source_value").isNotNull()
            & (
                (F.length("value_source_value") >= 80)
                | (F.col("report_role") != "unknown")
            )
        )
        .withColumn(
            "discipline",
            F.when(F.col("report_role") == "microbiology", "microbiology")
            .when(F.col("report_role") == "cytology", "cytology")
            .when(F.col("report_role").isin("histology"), "cellular_pathology")
            .when(F.col("report_role").isin("morphology", "immunophenotyping", "molecular", "cytogenetics"), "sihmds")
            .otherwise("other"),
        )
        .withColumn("report_text", F.col("value_source_value"))
        .withColumn("report_text_hash", F.sha2(F.regexp_replace(F.trim("value_source_value"), r"\s+", " "), 256))
        .withColumn("issued_dt", F.coalesce("ReportDate", "verified_dt_tm", "performed_dt_tm", "measurement_datetime"))
        # TZ_LOCAL_V1/pathology: linked (Millennium) rows are UTC instants; raw TFC LIMS rows are already Europe/London.
        .withColumn("issued_dt_local", F.when(F.col("source_table") == "raw", F.col("issued_dt")).otherwise(F.from_utc_timestamp(F.col("issued_dt"), "Europe/London")))
        .withColumn("lifecycle_status", lifecycle)
        .withColumn(
            "report_series_id",
            F.sha2(F.concat_ws("|", F.lit("pathology_report_series"), "pathology_accession_id", "source_table", "code", "report_role"), 256),
        )
        .withColumn("report_version_id", F.sha2(F.concat_ws("|", F.lit("pathology_report_version"), "source_record_key"), 256))
        .withColumn("report_code", F.col("code"))
        .withColumn("research_qi_only", F.lit(True))
    )
    version_window = Window.partitionBy("report_series_id").orderBy(
        F.col("issued_dt").asc_nulls_first(), F.col("source_sequence_start").asc_nulls_first(), F.col("source_record_key")
    )
    current_window = Window.partitionBy("report_series_id").orderBy(
        F.col("issued_dt").desc_nulls_last(), F.col("source_sequence_end").desc_nulls_last(), F.col("source_record_key").desc()
    )
    return (
        reports.withColumn("version_ordinal", F.row_number().over(version_window))
        .withColumn("supersedes_report_version_id", F.lag("report_version_id").over(version_window))
        .withColumn("valid_from", F.col("issued_dt"))
        .withColumn("valid_to", F.lead("issued_dt").over(version_window))
        .withColumn(
            "is_current",
            (F.row_number().over(current_window) == 1)
            & ~F.col("lifecycle_status").isin("entered_in_error", "cancelled"),
        )
    )


def _arm_pair_display(col):
    """PATH_XARM_20261128: a test display as the arm-pair table keys it (lower case, single spaces, trimmed)."""
    _, _, F, _ = _imports()
    return F.lower(F.trim(F.regexp_replace(col, r"\s+", " ")))


def build_result_equivalence_rows(spark, source_stage, report_rows, config: PipelineConfig, mapped=None):
    """Result-equivalence rows of the source stage's parents. `mapped` as in build_report_rows."""
    _, Window, F, _ = _imports()
    source_map = source_stage.select(
        "source_system",
        "source_parent_key",
        "pathology_accession_id",
        "person_projection_status",
    ).dropDuplicates(["source_system", "source_parent_key"])
    mapped = (mapped if mapped is not None else spark.table(config.map_pathology_table)).withColumn(
        "source_system",
        F.when(F.col("source_table") == "raw", "TFC_LIMS").otherwise("CERNER"),
    )
    base = (
        mapped.alias("mp")
        .join(
            source_map.alias("sm"),
            (F.col("mp.source_system") == F.col("sm.source_system"))
            & (F.col("mp.source_parent_key") == F.col("sm.source_parent_key")),
            "inner",
        )
        .select(
            "mp.*",
            F.col("sm.pathology_accession_id").alias("pathology_accession_id"),
            F.col("sm.person_projection_status").alias("person_projection_status"),
        )
        .withColumn("_value_norm", F.lower(F.regexp_replace(F.trim(F.coalesce("value_source_value", F.lit(""))), r"\s+", " ")))
        .withColumn("_unit_norm", F.lower(F.trim(F.coalesce("ucum_code", "unit_source_value", F.lit("")))))
        .withColumn("_result_dt", F.to_date("measurement_datetime"))
    )
    report_map = report_rows.select("source_record_key", "report_version_id", "lifecycle_status", "is_current").dropDuplicates(["source_record_key"])
    base = base.join(report_map, "source_record_key", "left")

    pair_map = None
    if config.enable_result_equivalence:
        # PATH_XARM_20261128: a TFC row and a Cerner row of one accession are the same result when their values are the same and
        # their dates at most a day apart, and either (route 1, same_omop_value_unit_date_v1) they carry the same
        # concept and unit, or (route 2, xarm_value_date_v1) the arm-pair table says that TFC test and that Cerner
        # line carry the same results. Route 2 is what pairs copies whose concepts or unit spellings differ
        # ('ng/L' / 'Nanograms/litre') or that are unmapped. Each row may pair once (1:1 guard below).
        raw = base.filter((F.col("source_table") == "raw") & (F.col("_value_norm") != "")).alias("r")
        linked = base.filter((F.col("source_table") == "linked") & (F.col("_value_norm") != "")).alias("l")
        arm_pairs = (spark.table(config.arm_pair_table).where(F.col("status") == "active")
                     .select(F.col("tfc_code").alias("_ap_tfc_code"), F.col("tfc_display_norm").alias("_ap_tfc_display"),
                             F.col("cerner_code").alias("_ap_cerner_code"),
                             F.col("cerner_display_norm").alias("_ap_cerner_display")).dropDuplicates().alias("ap"))
        same_concept = ((F.col("r.measurement_concept_id") == F.col("l.measurement_concept_id"))
                        & (F.col("r._unit_norm") == F.col("l._unit_norm")))
        listed = F.col("ap._ap_tfc_code").isNotNull()
        pairs = raw.join(
            linked,
            (F.col("r.pathology_accession_id") == F.col("l.pathology_accession_id"))
            & (F.col("r._value_norm") == F.col("l._value_norm"))
            & (F.abs(F.datediff(F.col("r._result_dt"), F.col("l._result_dt"))) <= 1)
            & (F.col("r.person_projection_status") == "eligible")
            & (F.col("l.person_projection_status") == "eligible"),
            "inner",
        ).join(
            arm_pairs,
            (F.col("ap._ap_tfc_code") == F.col("r.code"))
            & (F.col("ap._ap_tfc_display") == _arm_pair_display(F.col("r.description")))
            & (F.col("ap._ap_cerner_code") == F.col("l.code"))
            & (F.col("ap._ap_cerner_display") == _arm_pair_display(F.col("l.description"))),
            "left",
        ).where(
            F.coalesce(same_concept, F.lit(False)) | listed
        ).select(
            F.col("r.source_record_key").alias("raw_key"),
            F.col("l.source_record_key").alias("linked_key"),
            F.col("r.pathology_accession_id").alias("pathology_accession_id"),
            F.when(F.coalesce(same_concept, F.lit(False)), F.lit("same_omop_value_unit_date_v1"))
             .otherwise(F.lit("xarm_value_date_v1")).alias("pair_rule_id"),
            F.sha2(
                F.concat_ws(
                    "|",
                    F.lit("pathology_result_equivalence"),
                    F.col("r.pathology_accession_id"),
                    F.least(F.col("r.source_record_key"), F.col("l.source_record_key")),
                    F.greatest(F.col("r.source_record_key"), F.col("l.source_record_key")),
                ),
                256,
            ).alias("canonical_result_id"),
        )
        raw_count = pairs.groupBy("raw_key").count().withColumnRenamed("count", "raw_count")
        linked_count = pairs.groupBy("linked_key").count().withColumnRenamed("count", "linked_count")
        pairs = pairs.join(raw_count, "raw_key").join(linked_count, "linked_key").filter((F.col("raw_count") == 1) & (F.col("linked_count") == 1))
        pair_map = pairs.select(F.col("raw_key").alias("source_record_key"), "canonical_result_id", F.lit("preferred").alias("representation_role"), F.lit(True).alias("preferred_result_ind"), "pair_rule_id").unionByName(
            pairs.select(F.col("linked_key").alias("source_record_key"), "canonical_result_id", F.lit("alternate").alias("representation_role"), F.lit(False).alias("preferred_result_ind"), "pair_rule_id")
        )

    if pair_map is not None:
        base = base.join(pair_map, "source_record_key", "left")
    else:
        base = base.withColumn("canonical_result_id", F.lit(None).cast("string")).withColumn("representation_role", F.lit(None).cast("string")).withColumn("preferred_result_ind", F.lit(None).cast("boolean")).withColumn("pair_rule_id", F.lit(None).cast("string"))
    return (
        base.withColumn(
            "canonical_result_id",
            F.coalesce(
                "canonical_result_id",
                F.sha2(F.concat_ws("|", F.lit("pathology_result_unique"), "source_record_key"), 256),
            ),
        )
        .withColumn("match_group_key", F.sha2(F.concat_ws("|", F.lit("result_match_group"), "pathology_accession_id", F.coalesce(F.col("measurement_concept_id").cast("string"), "code"), "_value_norm", "_unit_norm"), 256))
        .withColumn("equivalence_rule_id", F.coalesce(F.col("pair_rule_id"), F.lit("unique_source_result_v1")))  # PATH_XARM_20261128
        .withColumn("equivalence_confidence", F.when(F.col("representation_role").isNotNull(), 1.0).otherwise(1.0))
        .withColumn("representation_role", F.coalesce("representation_role", F.lit("unique")))
        .withColumn("preferred_result_ind", F.coalesce("preferred_result_ind", F.lit(True)))
        .withColumn("lifecycle_status", F.coalesce("lifecycle_status", F.lit("unknown")))
        .withColumn("is_current", F.coalesce("is_current", F.lit(True)))
        .drop("pair_rule_id")
    )


def _candidate_contract_rows(candidates):
    return candidates.select(
        "link_candidate_id",
        "left_source_accession_id",
        "right_source_accession_id",
        "match_group_key",
        "candidate_rule_id",
        "candidate_status",
        "day_difference",
        "identifier_agreement",
        "identifier_conflict",
        "confidence",
        "evidence_json",
        "rule_version",
    )


def run_core(
    spark,
    config: PipelineConfig | None = None,
    *,
    full_reconcile: bool = True,
    touched_parent_keys=None,
    validate_stage_keys: bool = True,
) -> dict[str, dict[str, int]]:
    """Build pathology sidecars using Delta scratch stages on serverless compute."""

    from uuid import uuid4

    config = config or PipelineConfig()
    scratch_suffix = uuid4().hex
    scratch_tables: list[str] = []

    def materialize(frame, label: str):
        table_name = (
            f"{config.bronze_schema}."
            f"_pathology_expansion_{label}_{scratch_suffix}"
        )
        scratch_tables.append(table_name)
        (
            frame.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )
        return spark.table(table_name)

    try:
        ensure_contracts(spark, config)
        inputs = None
        if touched_parent_keys is not None:
            # Stage the narrow input scope once, then the scoped inputs themselves (PATH_EXPANSION_SCOPED_STAGES_V1):
            # from here on no step reads map_pathology, the LIMS samples or the Cerner order tables in full.
            scope_parents, scope_labs = core_input_scope(spark, config, touched_parent_keys)
            scope = (materialize(scope_parents, "scope_parents"), materialize(scope_labs, "scope_labs"))
            inputs = stage_scoped_inputs(spark, config, scope, materialize)
        source_stage = build_source_stage(spark, config, inputs=inputs, materialize=materialize)
        scoped_match_groups = None
        if touched_parent_keys is not None:
            _, _, F, _ = _imports()
            touched = _broadcast_keys(
                touched_parent_keys.select("source_system", "source_parent_key").dropDuplicates()
            )
            new_groups = source_stage.join(
                touched,
                ["source_system", "source_parent_key"],
                "inner",
            ).select("match_group_key")
            previous_groups = (
                spark.table(
                    f"{config.bronze_schema}.map_pathology_accession_source"
                )
                .join(
                    touched,
                    ["source_system", "source_parent_key"],
                    "inner",
                )
                .select("match_group_key")
            )
            # Staged: the group set is joined here and again by every scoped stale reconciliation below.
            scoped_match_groups = materialize(
                new_groups.unionByName(previous_groups).dropDuplicates(), "match_groups"
            )
            source_stage = source_stage.join(
                _broadcast_keys(scoped_match_groups),
                "match_group_key",
                "inner",
            )
            full_reconcile = False

        identity_stage = materialize(source_stage, "identity")
        candidates, merge_map = build_link_candidates(
            spark,
            identity_stage,
            config,
        )
        source_stage, aliases = apply_merge_map(identity_stage, merge_map)
        source_stage = materialize(source_stage, "source")

        # PATH_EXPANSION_SCOPED_STAGES_V1: the report and result-equivalence builders inner-join map_pathology to
        # the stage's parents. Filter it to those parents once, by broadcast, instead of shuffling all 1.9bn rows
        # in each builder. A full run keeps reading the whole table.
        output_map = None
        if inputs is not None:
            output_parents = materialize(source_stage.select("source_parent_key").distinct(), "output_parents")
            output_map = materialize(
                spark.table(config.map_pathology_table).join(
                    _broadcast_keys(output_parents), "source_parent_key", "left_semi"
                ),
                "output_map",
            )

        outputs = {
            "map_pathology_accession_source": build_accession_source_rows(
                source_stage
            ),
            "map_pathology_accession_link_candidate": _candidate_contract_rows(
                candidates
            ),
            "map_pathology_accession_alias": aliases,
            "map_pathology_accession": build_accession_rows(
                spark,
                source_stage,
                config,
            ),
        }
        outputs["map_pathology_requested_test"] = build_requested_test_rows(
            spark,
            source_stage,
            config,
        )
        reports = materialize(
            build_report_rows(spark, source_stage, config, mapped=output_map),
            "report",
        )
        outputs["map_pathology_report"] = reports
        outputs["map_pathology_result_equivalence"] = (
            build_result_equivalence_rows(
                spark,
                source_stage,
                reports,
                config,
                mapped=output_map,
            )
        )

        metrics: dict[str, dict[str, int]] = {}
        registry_tables = {
            "map_pathology_accession",
            "map_pathology_accession_alias",
        }
        for name, frame in outputs.items():
            item = contract(name)
            stale_update = None
            delete_not_matched = (
                full_reconcile
                and name not in registry_tables
                and name != "map_pathology_accession_source"
            )
            if full_reconcile and name == "map_pathology_accession_source":
                _, _, F, _ = _imports()
                stale_update = {
                    "is_current": F.lit(False),
                    "ADC_UPDT": F.current_timestamp(),
                }
            metrics[name] = merge_contract(
                spark,
                f"{config.bronze_schema}.{name}",
                frame,
                item,
                delete_not_matched=delete_not_matched,
                stale_update=stale_update,
                validate_stage_keys=validate_stage_keys,
            )

        if scoped_match_groups is not None:
            scoped_accessions = source_stage.select(
                "pathology_accession_id"
            ).dropDuplicates()
            scope_by_table = {
                "map_pathology_accession_source": (
                    scoped_match_groups,
                    "match_group_key",
                    True,
                ),
                "map_pathology_accession_link_candidate": (
                    scoped_match_groups,
                    "match_group_key",
                    False,
                ),
                "map_pathology_requested_test": (
                    scoped_accessions,
                    "pathology_accession_id",
                    False,
                ),
                "map_pathology_report": (
                    scoped_accessions,
                    "pathology_accession_id",
                    False,
                ),
                "map_pathology_result_equivalence": (
                    scoped_accessions,
                    "pathology_accession_id",
                    False,
                ),
            }
            for name, (scope, scope_column, mark_inactive) in (
                scope_by_table.items()
            ):
                stale = reconcile_scoped_stale(
                    spark,
                    f"{config.bronze_schema}.{name}",
                    outputs[name],
                    contract(name),
                    scope,
                    scope_column,
                    mark_inactive=mark_inactive,
                )
                metrics[name]["stale_reconciled"] = stale

        return metrics
    finally:
        for table_name in reversed(scratch_tables):
            try:
                spark.sql(f"DROP TABLE IF EXISTS {qn(table_name)}")
            except Exception as cleanup_error:
                print(
                    f"[PATHOLOGY][WARN] scratch cleanup failed for "
                    f"{table_name}: {cleanup_error}"
                )


# PATH_EXPANSION_LANES_V1: result equivalence alone, for parents whose map_pathology updates changed only the columns
# that lane reads (measurement_concept_id / ucum_code / unit_source_value). Same builder, same contract, same scoped
# stale reconciliation as run_core's last stage, fed from the persisted accession sources and reports.
def run_result_equivalence_only(spark, config: PipelineConfig, parent_keys, record_keys=None) -> dict[str, int]:
    """Recompute map_pathology_result_equivalence for `parent_keys`. With raw/linked pairing off
    (config.enable_result_equivalence False; production runs with it True since PATH_XARM_20261128) every row depends only on its own map_pathology row,
    its parent's accession and its report version, so only `record_keys` are rewritten. With pairing on, every current
    accession of the parents is recomputed and stale rows inside them reconciled, exactly as run_core's last stage."""
    _, _, F, _ = _imports()
    ensure_contracts(spark, config)
    sources = spark.table(f"{config.bronze_schema}.map_pathology_accession_source").filter(F.col("is_current") == True)
    keys = parent_keys.select("source_system", "source_parent_key").dropDuplicates()
    accessions = sources.join(keys, ["source_system", "source_parent_key"], "inner").select("pathology_accession_id").dropDuplicates()
    record_scoped = record_keys is not None and not config.enable_result_equivalence
    source_stage = sources.join(keys if record_scoped else accessions,
                                ["source_system", "source_parent_key"] if record_scoped else "pathology_accession_id", "inner")
    reports = spark.table(f"{config.bronze_schema}.map_pathology_report").join(accessions, "pathology_accession_id", "inner")
    rows = build_result_equivalence_rows(spark, source_stage, reports, config)
    if record_scoped:
        rows = rows.join(record_keys.select("source_record_key").dropDuplicates(), "source_record_key", "left_semi")
    name = "map_pathology_result_equivalence"
    table_name = f"{config.bronze_schema}.{name}"
    metrics = merge_contract(spark, table_name, rows, contract(name), validate_stage_keys=False)
    if not record_scoped:
        metrics["stale_reconciled"] = reconcile_scoped_stale(
            spark, table_name, rows, contract(name), accessions, "pathology_accession_id", mark_inactive=False
        )
    return metrics
