# Databricks notebook source
# MAGIC %run ./Anon__anon_matcher_lib

# COMMAND ----------

# MAGIC %run ./Anon__markup_text

# COMMAND ----------

"""Config-driven bronze anonymous-text engine.

The default registry targets dev twins only. Production table names belong in the
human-gated promotion runbook and must never be introduced here implicitly.
"""

# RDE_REPAIR_20260901_BOUNDED_ANON
# ANON_B1_PERF_20260904_V1
# ANON_B1_MERGE_METRIC_20260905_V1
# ANON_DRIFT_SETTLE_V1 (2026-11-28)
# ANON_PLAN_ONCE_V1 (2026-12-06): one candidate pass per run + literal prefilter before the markup sniff
import json
import math
import random
import re
import time
import uuid
from datetime import datetime, timedelta, timezone

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, LongType, StringType, StructField, StructType


DEFAULT_MAX_RUNTIME_SECONDS = 14400
DEADLINE_RESERVE_SECONDS = 900

if "ANON_ACTION" in globals():
    ACTION = str(ANON_ACTION).strip()
    FEED = str(ANON_FEED).strip()
    CONTROL_SCHEMA = str(ANON_CONTROL_SCHEMA).strip()
    TARGET_SCHEMA = str(
        globals().get("ANON_TARGET_SCHEMA", "4_prod.bronze")
    ).strip()
    MAX_BATCHES = int(ANON_MAX_BATCHES)
    MAX_RUNTIME_SECONDS = int(
        globals().get("ANON_MAX_RUNTIME_SECONDS", DEFAULT_MAX_RUNTIME_SECONDS)
    )
    WORK_CAP_ROWS = int(globals().get("ANON_WORK_CAP_ROWS", 0))
    RUN_ID = str(ANON_RUN_ID).strip() or uuid.uuid4().hex
    PRODUCTION_CONFIRMATION = str(
        globals().get("ANON_PRODUCTION_CONFIRMATION", "")
    ).strip()
    SKIP_FINGERPRINT_REFRESH = str(
        globals().get("ANON_SKIP_FINGERPRINT_REFRESH", "false")
    ).strip().lower() in {"1", "true", "yes"}
else:
    for name, default in [
        ("action", "run"),
        ("feed", "mill_blob_text"),
        ("control_schema", "6_mgmt.anon"),
        ("target_schema", "4_prod.bronze"),
        ("max_batches", "1000"),
        ("max_runtime_seconds", str(DEFAULT_MAX_RUNTIME_SECONDS)),
        ("work_cap_rows", "0"),
        ("run_id", ""),
        ("production_confirmation", ""),
        ("skip_fingerprint_refresh", "false"),
    ]:
        dbutils.widgets.text(name, default)

    ACTION = dbutils.widgets.get("action").strip()
    FEED = dbutils.widgets.get("feed").strip()
    CONTROL_SCHEMA = dbutils.widgets.get("control_schema").strip()
    TARGET_SCHEMA = dbutils.widgets.get("target_schema").strip() or "4_prod.bronze"
    MAX_BATCHES = int(dbutils.widgets.get("max_batches") or "1000")
    MAX_RUNTIME_SECONDS = int(
        dbutils.widgets.get("max_runtime_seconds") or str(DEFAULT_MAX_RUNTIME_SECONDS)
    )
    WORK_CAP_ROWS = int(dbutils.widgets.get("work_cap_rows") or "0")
    RUN_ID = dbutils.widgets.get("run_id").strip() or uuid.uuid4().hex
    PRODUCTION_CONFIRMATION = dbutils.widgets.get("production_confirmation").strip()
    SKIP_FINGERPRINT_REFRESH = dbutils.widgets.get(
        "skip_fingerprint_refresh"
    ).strip().lower() in {"1", "true", "yes"}

if MAX_BATCHES < 1:
    raise ValueError("max_batches must be positive")
if MAX_RUNTIME_SECONDS < DEADLINE_RESERVE_SECONDS + 60:
    raise ValueError(
        f"max_runtime_seconds must be at least {DEADLINE_RESERVE_SECONDS + 60}"
    )
if WORK_CAP_ROWS < 0:
    raise ValueError("work_cap_rows must be zero (uncapped) or positive")

ENGINE_STARTED_MONOTONIC = time.monotonic()


def _elapsed_seconds():
    return round(time.monotonic() - ENGINE_STARTED_MONOTONIC, 1)


def _deadline_reached():
    return (
        time.monotonic() - ENGINE_STARTED_MONOTONIC
        >= MAX_RUNTIME_SECONDS - DEADLINE_RESERVE_SECONDS
    )


# RELATIVE_STOPWORDS_V1 (2026-11-30): v3.4 = v3.3 with relative/informant stopwords (matcher RELATIVE_STOPWORDS).
REDACTOR_VERSION = "v3.5"  # MARKUP_NORMALISE_V1 (2026-12-01): source markup -> plain text before redaction
FINGERPRINT_OVERLAP_DAYS = 7
# person_identifier_current.refreshed_at is assigned when the 7-day-overlapped
# source refresh actually changes a bundle, so a second overlap here would replay
# the same persons on every run for a day and prevent immediate quiescence.
DRIFT_OVERLAP_DAYS = 0
_RETRYABLE_MERGE_TOKENS = (
    "ConcurrentAppendException", "ConcurrentDeleteReadException",
    "ConcurrentDeleteDeleteException", "ConcurrentTransactionException",
    "MetadataChangedException", "ProtocolChangedException",
    "DELTA_CONCURRENT_APPEND", "DELTA_CONCURRENT_DELETE_READ",
    "DELTA_CONCURRENT_DELETE_DELETE", "DELTA_CONCURRENT_TRANSACTION",
    "DELTA_METADATA_CHANGED", "DELTA_PROTOCOL_CHANGED",
)


def _merge_with_retry(sql, label, attempts=6):
    """Run a Delta MERGE, retrying only on optimistic-concurrency conflicts."""
    delay = 30
    for attempt in range(1, attempts + 1):
        try:
            return spark.sql(sql).first()
        except Exception as exc:
            text = f"{type(exc).__name__}: {exc}"
            if attempt == attempts or not any(
                token in text for token in _RETRYABLE_MERGE_TOKENS
            ):
                raise
            print(json.dumps({
                "event": "anon_merge_retry", "label": label, "attempt": attempt,
                "sleep_seconds": delay, "error": text[:300],
            }, sort_keys=True))
            time.sleep(delay + random.uniform(0, delay))
            delay = min(delay * 2, 300)


def _verify_merged_batch(cfg, stage, update_columns, expected_rows):
    """Verify exact target state when Delta's MERGE row metric is inconsistent."""
    staged = spark.table(stage).alias("s")
    target = (
        spark.table(cfg["table"])
        .select(
            *cfg["key_cols"],
            *update_columns,
            F.lit(1).alias("_anon_target_match"),
        )
        .alias("t")
    )
    join_condition = None
    for column in cfg["key_cols"]:
        term = F.col(f"t.`{column}`").eqNullSafe(F.col(f"s.`{column}`"))
        join_condition = term if join_condition is None else join_condition & term
    mismatch = F.col("t._anon_target_match").isNull()
    for column in update_columns:
        mismatch = mismatch | ~F.col(f"t.`{column}`").eqNullSafe(
            F.col(f"s.`{column}`")
        )
    metrics = (
        staged.join(target, join_condition, "left")
        .agg(
            F.count("*").alias("joined_rows"),
            F.count(F.col("t._anon_target_match")).alias("matched_rows"),
            F.sum(mismatch.cast("long")).alias("mismatch_rows"),
        )
        .first()
    )
    result = {
        "expected_rows": int(expected_rows),
        "joined_rows": int(metrics.joined_rows or 0),
        "matched_rows": int(metrics.matched_rows or 0),
        "mismatch_rows": int(metrics.mismatch_rows or 0),
    }
    result["exact"] = (
        result["joined_rows"] == result["expected_rows"]
        and result["matched_rows"] == result["expected_rows"]
        and result["mismatch_rows"] == 0
    )
    return result


def _accept_verified_merge_metric_mismatch(label, merge_result, verification):
    if not verification["exact"]:
        raise AssertionError(
            f"merge fan-out/miss: label={label}, merge_result={merge_result}, "
            f"verification={verification}"
        )
    print(json.dumps({
        "event": "anon_merge_metric_mismatch_verified",
        "label": label,
        "merge_result": merge_result,
        "verification": verification,
    }, default=str, sort_keys=True))


if TARGET_SCHEMA == "4_prod.bronze":
    if CONTROL_SCHEMA != "6_mgmt.anon":
        raise RuntimeError("production target requires control_schema=6_mgmt.anon")
    if PRODUCTION_CONFIRMATION != "RUN_PRODUCTION_ANON_V3_3":
        raise RuntimeError(
            "Production execution is disabled without "
            "production_confirmation=RUN_PRODUCTION_ANON_V3_3"
        )
elif TARGET_SCHEMA.startswith("8_dev."):
    if not CONTROL_SCHEMA.startswith("8_dev."):
        raise RuntimeError("dev target_schema requires an 8_dev control_schema")
else:
    raise RuntimeError(
        f"target_schema {TARGET_SCHEMA!r} must be exactly 4_prod.bronze or under 8_dev."
    )

STATE_COLS = [
    "anon_status",
    "anon_redactor_version",
    "anon_source_text_sha",
    "anon_identity_fingerprint",
    "anon_context_fingerprint",
    "anon_redaction_count",
    "anon_processed_at",
]
IDENTITY_VALUE_COLUMNS = [
    "first_names", "middle_names", "last_names", "nickname_tokens", "aliases",
    "relatives", "informants", "addresses", "dob", "identity_fingerprint",
]
WORK_BUCKET_COUNT = 256
# Keep identity-table bucketing stable; use finer independent work buckets.
WORK_BATCH_BUCKET_COUNT = 4096
MIN_WORK_BATCH_BUCKET_COUNT = 64
TARGET_ROWS_PER_WORK_BUCKET = 5000

FEED_REGISTRY = {
    "mill_blob_text": dict(
        table="4_prod.bronze.mill_blob_text",
        key_cols=["BLOB_VERSION_ID"],
        text_cols={"BLOB_TEXT": "anon_text"},
        eligibility="STATUS = 'Decoded' AND BLOB_TEXT IS NOT NULL AND BLOB_TEXT != ''",
        person_routes=[("mill_event", "EVENT_ID"), ("encounter", "ENCNTR_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5", "v2-prod-legacy"},
        unresolved_retry_days=28,
        batch_persons=10000,
        batch_resolved_rows=100000,
        batch_text_chars=200000000,
        legacy_state_batch_rows=500000,
        batch_unresolved_rows=50000,
        grain_validated=True,
        grain_evidence="Production repair applied 2026-08-25; BLOB_VERSION_ID is unique and non-null",
    ),
    "neonatal_episode_narrative": dict(
        table="4_prod.bronze.map_neonatal_episode_narrative",
        key_cols=["EntityID"],
        text_cols={
            "FinalSummaryText": "anon_final_summary_text",
            "BirthSummary": "anon_birth_summary",
            "EpisodeSummary": "anon_episode_summary",
            "DiagnosisDuringStay": "anon_diagnosis_during_stay",
            "DrugsDuringStay": "anon_drugs_during_stay",
            "MaternalMedicalNotes": "anon_maternal_medical_notes",
        },
        eligibility=" OR ".join([
            f"coalesce(trim({column}), '') != ''"
            for column in [
                "FinalSummaryText", "BirthSummary", "EpisodeSummary",
                "DiagnosisDuringStay", "DrugsDuringStay", "MaternalMedicalNotes",
            ]
        ]),
        person_routes=[("direct_person", "BABY_PERSON_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="A1 registry grain EntityID; A3 twin validates non-null uniqueness",
    ),
    "elective_access_comment": dict(
        table="4_prod.bronze.map_elective_access_list",
        key_cols=["SOURCE_SYSTEM_OID", "WAITING_LIST_OID"],
        text_cols={"COMMENTS": "anon_comments"},
        eligibility="coalesce(trim(COMMENTS), '') != ''",
        person_routes=[("direct_person", "PERSON_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="A1 composite grain; A3 twin validates non-null uniqueness",
    ),
    # IQEMO_NOTES_FORMS_V1: iQemo patient notes (bronze cancer_iqemo_notes_forms, publish() MERGE keyed on
    # PATIENT_NOTE_KEY, so the producer never replaces the table and the anon columns persist in place).
    "iqemo_patient_note": dict(
        table="4_prod.bronze.map_iqemo_patient_note",
        key_cols=["PATIENT_NOTE_ID"],
        text_cols={"NOTE_TEXT": "anon_note_text"},
        eligibility="coalesce(trim(NOTE_TEXT), '') != ''",
        person_routes=[("direct_person", "PERSON_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="Bronze grain PATIENT_NOTE_ID (cancer_iqemo_notes_forms preflight asserts source uniqueness; publish asserts key uniqueness)",
    ),
    "endobase_exam": dict(
        table="4_prod.bronze.map_endobase_exam_term",
        key_cols=["ENDOBASE_EXAM_TERM_ID"],
        text_cols={"TERM_TEXT": "anon_term_text"},
        eligibility="coalesce(SOURCE_PRESENT_IND, true) AND coalesce(trim(TERM_TEXT), '') != ''",
        person_routes=[
            ("direct_person", "PERSON_ID"),
            ("lookup", {
                "source": "ENDOBASE_EXAM_ID",
                "table": "4_prod.bronze.map_endobase_exam",
                "key": "ENDOBASE_EXAM_ID",
                "person": "MILL_ENCNTR_ID",
                "via_encounter": True,
            }),
        ],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence=(
            "A1 term grain; 2026-09-04: PERSON_ID populated on 99.85% of terms, "
            "exam encounter as agreement route"
        ),
    ),
    "order_comment": dict(
        table="4_prod.bronze.map_order_comment",
        key_cols=["ORDER_ID", "ACTION_SEQUENCE", "COMMENT_TYPE_CD"],
        text_cols={"COMMENT_TEXT": "anon_comment_text"},
        eligibility="TEXT_AVAILABLE_IND = true AND length(nullif(trim(COMMENT_TEXT), '')) > 100",
        person_routes=[
            ("lookup", {
                "source": "ORDER_ID", "table": "4_prod.bronze.map_orders",
                "key": "ORDER_ID", "person": "PERSON_ID",
            }),
            ("lookup", {
                "source": "ORDER_ID", "table": "4_prod.bronze.map_orders",
                "key": "ORDER_ID", "person": "ENCNTR_ID", "via_encounter": True,
            }),
        ],
        priority_col="PIPELINE_UPDT_DT_TM",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence=(
            "A1 composite grain; map_orders ORDER_ID unique on 643,578,167 rows "
            "(2026-09-04)"
        ),
    ),
    "pacs_report": dict(
        table="4_prod.bronze.map_pacs_report",
        key_cols=["PACS_REPORT_ID"],
        text_cols={"REPORT_TEXT": "anon_report_text"},
        eligibility="coalesce(trim(REPORT_TEXT), '') != ''",
        person_routes=[("direct_person", "PERSON_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True, grain_evidence="Bronze PACS report grain PACS_REPORT_ID",
    ),
    "pacs_report_bridge": dict(
        table="4_prod.bronze.map_pacs_report_text_bridge",
        key_cols=["REPORT_ID"],
        text_cols={"BRIDGED_TEXT": "anon_bridged_text"},
        eligibility="coalesce(trim(BRIDGED_TEXT), '') != ''",
        person_routes=[("mill_event", "EVENT_ID")],
        priority_col="PIPELINE_UPDT_DT_TM",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="Bronze PACS bridge grain REPORT_ID; identity routes through EVENT_ID",
    ),
    "pacs_request": dict(
        table="4_prod.bronze.map_pacs_examination",
        key_cols=["PACS_EXAMINATION_ID"],
        text_cols={
            "CLINICAL_QUESTION": "anon_clinical_question",
            "CLINICAL_ANAMNESIS": "anon_clinical_anamnesis",
            "CLINICAL_QUESTION_EXAM_SEGMENT": "anon_clinical_question_exam_segment",
            "CLINICAL_ANAMNESIS_EXAM_SEGMENT": "anon_clinical_anamnesis_exam_segment",
        },
        eligibility=(
            "coalesce(trim(CLINICAL_QUESTION), '') != '' "
            "OR coalesce(trim(CLINICAL_ANAMNESIS), '') != '' "
            "OR coalesce(trim(CLINICAL_QUESTION_EXAM_SEGMENT), '') != '' "
            "OR coalesce(trim(CLINICAL_ANAMNESIS_EXAM_SEGMENT), '') != ''"
        ),
        person_routes=[("direct_person", "PERSON_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence=(
            "Bronze PACS examination grain PACS_EXAMINATION_ID (MERGE key of "
            "pacs_update_table); request text registered pacs_integration_20260924"
        ),
    ),
    "text_event": dict(
        table="4_prod.bronze.map_text_events",
        key_cols=["EVENT_ID"],
        text_cols={"TEXT_RESULT": "anon_text_result"},
        eligibility="length(nullif(trim(TEXT_RESULT), '')) > 100",
        person_routes=[("direct_person", "PERSON_ID"), ("encounter", "ENCNTR_ID")],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence=(
            "A1 registry grain EVENT_ID; floor matches silver document constructor "
            "(>100 chars)"
        ),
    ),
    "pathology_report": dict(
        table="4_prod.bronze.map_pathology_report",
        key_cols=["report_version_id"],
        text_cols={"report_text": "anon_report_text"},
        eligibility="coalesce(trim(report_text), '') != ''",
        person_routes=[
            ("lookup", {
                "source": "pathology_accession_id",
                "table": "4_prod.bronze.map_pathology_accession",
                "key": "pathology_accession_id",
                "person": "canonical_person_id",
                "key_type": "string",
                "filter": "lower(trim(person_resolution_status)) = 'eligible'",
            }),
        ],
        priority_col="ADC_UPDT",
        accepted_versions={"v3.2", "v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=250000, batch_resolved_rows=250000,
        batch_unresolved_rows=250000, batch_text_chars=40000000,
        grain_validated=True,
        grain_evidence=(
            "A1 report-version grain; eligible accession person via "
            "map_pathology_accession (151,143,528 eligible of 172,518,977)"
        ),
    ),
    "safety_text_fragment": dict(
        table="4_prod.bronze.map_safety_text_fragment",
        key_cols=["FRAGMENT_ID"],
        text_cols={"TEXT": "anon_text"},
        eligibility="coalesce(SOURCE_PRESENT_IND, true) AND length(trim(TEXT)) > 0",
        person_routes=[("document_context", {
            "context_key": "INC_ID",
            "record_identifiers": {
                "table": "4_prod.bronze.map_safety_incident", "key": "RECORDID",
                "names": ["INC_NAME", "INC_REPNAME", "INC_INVESTIGATOR", "INC_MGR"],
                "dobs": ["INC_DOB"], "postcodes": ["INC_POSTCODE"],
            },
            "linked_contacts": {
                "table": "4_prod.bronze.map_safety_incident_participant", "key": "INC_ID",
                "names": ["CON_SURNAME", "CON_FORENAMES", "CON_TITLE"],
                "dobs": ["CON_DOB", "LINK_DOD"],
                "identifiers": ["CON_NHSNO", "CON_MRN"],
                "postcodes": ["CON_POSTCODE"], "addresses": ["CON_ADDRESS"],
                "person_col": "PERSON_ID",
            },
            "pattern_recognisers": ["nhs_number", "uk_postcode", "phone", "dob_in_context"],
            "context_fingerprint_col": "CONTEXT_FINGERPRINT_CURRENT",
        })],
        priority_col="PRIORITY_DT_TM",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="TDX Task 4 fragment identity acceptance 2026-09-13",
    ),
    "prearrival": dict(
        table="4_prod.bronze.map_prearrival",
        key_cols=["TRACKING_PREARRIVAL_ID"],
        text_cols={"CHIEF_COMPLAINT": "anon_chief_complaint"},
        eligibility="length(trim(CHIEF_COMPLAINT)) > 0",
        person_routes=[("document_context", {
            "context_key": "TRACKING_PREARRIVAL_ID",
            "record_identifiers": {
                "table": "4_prod.bronze.map_prearrival", "key": "TRACKING_PREARRIVAL_ID",
                "names": ["FIRST_NAME", "LAST_NAME", "PCP_PROVIDER_NAME", "REG_PRSNL_NAME"],
                "dobs": ["BIRTH_DT_TM"],
            },
            "resolved_person_col": "LINKED_PERSON_ID",
            "pattern_recognisers": ["nhs_number", "uk_postcode", "phone", "dob_in_context"],
        })],
        priority_col="SOURCE_ADC_UPDT",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="TDX Task 1 TRACKING_PREARRIVAL_ID acceptance 2026-09-13",
    ),
    "tracking_location_stay": dict(
        table="4_prod.bronze.map_tracking_location_stay",
        key_cols=["TRACKING_LOCATOR_ID"],
        text_cols={"TRACKING_REASON_COMMENT": "anon_tracking_reason_comment"},
        eligibility="length(trim(TRACKING_REASON_COMMENT)) > 0",
        person_routes=[
            ("direct_person", "PERSON_ID"),
            ("document_context", {
                "context_key": "TRACKING_LOCATOR_ID",
                "pattern_recognisers": ["nhs_number", "uk_postcode", "phone"],
            }),
        ],
        priority_col="SOURCE_ADC_UPDT",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="TDX Task 1 TRACKING_LOCATOR_ID acceptance 2026-09-13",
    ),
    "pending_movement": dict(
        table="4_prod.bronze.map_pending_movement",
        key_cols=["ENCNTR_PENDING_ID"],
        text_cols={"TRANSACTION_REASON": "anon_transaction_reason"},
        eligibility="length(trim(TRANSACTION_REASON)) > 0",
        person_routes=[
            ("direct_person", "PERSON_ID"),
            ("encounter", "ENCNTR_ID"),
            ("document_context", {
                "context_key": "ENCNTR_PENDING_ID",
                "pattern_recognisers": ["nhs_number", "uk_postcode", "phone"],
            }),
        ],
        priority_col="SOURCE_ADC_UPDT",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="TDX Task 1 ENCNTR_PENDING_ID acceptance 2026-09-13",
    ),
    "location_attribute_history": dict(
        table="4_prod.bronze.map_location_attribute_history",
        key_cols=["ATTRIBUTE_ROW_ID"],
        text_cols={"VALUE_STRING": "anon_value_string", "DESCRIPTION": "anon_description"},
        eligibility="length(trim(VALUE_STRING)) > 0 OR length(trim(DESCRIPTION)) > 0",
        person_routes=[("document_context", {
            "context_key": "ATTRIBUTE_ROW_ID",
            "pattern_recognisers": ["nhs_number", "uk_postcode", "phone", "any_dob_shaped_date"],
        })],
        priority_col="SOURCE_ADC_UPDT",
        accepted_versions={"v3.3", "v3.4", "v3.5"}, unresolved_retry_days=28,
        batch_persons=100000, batch_unresolved_rows=100000,
        grain_validated=True,
        grain_evidence="TDX Task 1 ATTRIBUTE_ROW_ID acceptance 2026-09-13",
    ),
}

if "ANON_FEED_REGISTRY" in globals():
    FEED_REGISTRY = ANON_FEED_REGISTRY


def _apply_target_schema(registry, target_schema):
    """Re-point feed tables for dev; route and identifier sources stay read-only prod."""
    if not target_schema or target_schema == "4_prod.bronze":
        return registry
    repointed = {}
    for feed, cfg in registry.items():
        cfg = dict(cfg)
        if cfg["table"].startswith("4_prod.bronze."):
            cfg["table"] = target_schema + cfg["table"][len("4_prod.bronze"):]
        routes = []
        for route_kind, route_spec in cfg.get("person_routes", []):
            if route_kind == "document_context":
                route_spec = dict(route_spec)
                for source_name in ("record_identifiers", "linked_contacts"):
                    if route_spec.get(source_name):
                        source_spec = dict(route_spec[source_name])
                        if source_spec["table"].startswith("4_prod.bronze."):
                            source_spec["table"] = (
                                target_schema + source_spec["table"][len("4_prod.bronze"):]
                            )
                        route_spec[source_name] = source_spec
            routes.append((route_kind, route_spec))
        cfg["person_routes"] = routes
        repointed[feed] = cfg
    return repointed


FEED_REGISTRY = _apply_target_schema(FEED_REGISTRY, TARGET_SCHEMA)


def _safe_name(value):
    return re.sub(r"[^A-Za-z0-9_]", "_", value)


def _assert_feed_grain_approved(feed):
    cfg = FEED_REGISTRY[feed]
    if not cfg.get("grain_validated", False):
        raise RuntimeError(f"{feed} grain gate blocked: {cfg.get('grain_blocker', 'not validated')}")


def ensure_control_tables(spark):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CONTROL_SCHEMA}")
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {CONTROL_SCHEMA}.person_identifier_current (
          person_id BIGINT NOT NULL,
          first_names ARRAY<STRING>,
          middle_names ARRAY<STRING>,
          last_names ARRAY<STRING>,
          nickname_tokens ARRAY<STRING>,
          aliases ARRAY<STRING>,
          relatives ARRAY<STRING>,
          informants ARRAY<STRING>,
          addresses ARRAY<STRUCT<
            STREET_ADDR: STRING, STREET_ADDR2: STRING, STREET_ADDR3: STRING,
            STREET_ADDR4: STRING, CITY: STRING, COUNTY: STRING, STATE: STRING,
            COUNTRY: STRING, ZIPCODE: STRING, POSTAL_IDENTIFIER: STRING>>,
          dob DATE,
          identity_fingerprint STRING NOT NULL,
          refreshed_at TIMESTAMP NOT NULL,
          _anon_bucket INT NOT NULL
        ) USING DELTA
        PARTITIONED BY (_anon_bucket)"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {CONTROL_SCHEMA}.engine_progress (
          feed STRING NOT NULL,
          lane STRING NOT NULL,
          cursor STRING,
          batch_rows BIGINT,
          run_id STRING NOT NULL,
          started_at TIMESTAMP,
          finished_at TIMESTAMP,
          last_refresh_ts TIMESTAMP,
          status STRING,
          detail STRING
        ) USING DELTA"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {CONTROL_SCHEMA}.engine_errors (
          feed STRING, run_id STRING, row_key STRING, error_detail STRING, recorded_at TIMESTAMP
        ) USING DELTA"""
    )
    spark.sql(
        f"""CREATE TABLE IF NOT EXISTS {CONTROL_SCHEMA}.anon_fingerprint_ack (
          feed STRING NOT NULL, row_key STRING NOT NULL, identity_fingerprint STRING,
          state_hash STRING NOT NULL, acked_at TIMESTAMP, run_id STRING
        ) USING DELTA"""
    )


def tag_control_tables(spark):
    """Apply IG tags once from init_controls, avoiding concurrent metadata writes."""
    tag_levels = {
        "person_identifier_current": {
            "person_id": ("4", "2"),
            "first_names": ("4", "2"),
            "middle_names": ("4", "2"),
            "last_names": ("4", "2"),
            "nickname_tokens": ("4", "2"),
            "aliases": ("4", "2"),
            "relatives": ("4", "2"),
            "informants": ("4", "2"),
            "addresses": ("4", "2"),
            "dob": ("4", "2"),
            "identity_fingerprint": ("2", "1"),
            "refreshed_at": ("1", "1"),
            "_anon_bucket": ("1", "1"),
        },
        "engine_progress": {name: ("1", "1") for name in [
            "feed", "lane", "cursor", "batch_rows", "run_id", "started_at",
            "finished_at", "last_refresh_ts", "status", "detail",
        ]},
        "engine_errors": {
            "feed": ("1", "1"), "run_id": ("1", "1"), "row_key": ("1", "1"),
            "error_detail": ("2", "1"), "recorded_at": ("1", "1"),
        },
        "anon_fingerprint_ack": {
            "feed": ("1", "1"), "row_key": ("1", "1"), "identity_fingerprint": ("2", "1"),
            "state_hash": ("1", "1"), "acked_at": ("1", "1"), "run_id": ("1", "1"),
        },
    }
    for table, columns in tag_levels.items():
        for column, (risk, severity) in columns.items():
            spark.sql(
                f"ALTER TABLE {CONTROL_SCHEMA}.{table} ALTER COLUMN {column} "
                f"SET TAGS ('ig_risk'='{risk}','ig_severity'='{severity}')"
            )


def _unique_map(df, key_col, person_col, prefix):
    grouped = (
        df.select(
            F.col(key_col).alias("_route_key"),
            F.col(person_col).cast("long").alias("_candidate_person"),
        )
        .where(F.col("_route_key").isNotNull() & F.col("_candidate_person").isNotNull())
        .groupBy("_route_key")
        .agg(
            F.countDistinct("_candidate_person").alias(f"_{prefix}_person_count"),
            F.max("_candidate_person").alias(f"_{prefix}_person"),
        )
    )
    return grouped.withColumn(
        f"_{prefix}_person",
        F.when(F.col(f"_{prefix}_person_count") == 1, F.col(f"_{prefix}_person")),
    )


def _route_map(spark, rows_df, route_kind, source_column, index):
    prefix = f"route_{index}"
    if route_kind == "direct_person":
        return None, prefix
    if route_kind == "encounter":
        route_keys = rows_df.select(
            F.col(source_column).cast("long").alias("_scope_route_key")
        ).where(F.col("_scope_route_key").isNotNull()).distinct()
        encounters = spark.table("4_prod.raw.mill_encounter").select(
            F.col("ENCNTR_ID").cast("long").alias("route_key"),
            F.col("PERSON_ID").cast("long").alias("route_person"),
        ).join(
            F.broadcast(route_keys),
            F.col("route_key") == F.col("_scope_route_key"),
            "left_semi",
        )
        return _unique_map(encounters, "route_key", "route_person", prefix), prefix
    if route_kind == "mill_event":
        event_keys = rows_df.select(
            F.col(source_column).cast("long").alias("_scope_event_id")
        ).where(F.col("_scope_event_id").isNotNull()).distinct()
        scoped_events = (
            spark.table("4_prod.raw.mill_clinical_event")
            .select(
                F.col("EVENT_ID").cast("long").alias("route_key"),
                F.col("ENCNTR_ID").cast("long").alias("_event_encounter_key"),
                F.col("PERSON_ID").cast("long").alias("_event_person"),
            )
            .join(
                F.broadcast(event_keys),
                F.col("route_key") == F.col("_scope_event_id"),
                "left_semi",
            )
        )
        encounter_keys = scoped_events.select(
            F.col("_event_encounter_key").alias("_scope_encounter_key")
        ).where(F.col("_scope_encounter_key").isNotNull()).distinct()
        encounter_map = _unique_map(
            spark.table("4_prod.raw.mill_encounter").select(
                F.col("ENCNTR_ID").cast("long").alias("encounter_key"),
                F.col("PERSON_ID").cast("long").alias("encounter_person"),
            ).join(
                F.broadcast(encounter_keys),
                F.col("encounter_key") == F.col("_scope_encounter_key"),
                "left_semi",
            ),
            "encounter_key",
            "encounter_person",
            "event_encounter",
        ).select(
            F.col("_route_key").alias("_encounter_key"),
            F.col("_event_encounter_person").alias("_encounter_person"),
        )
        events = (
            scoped_events
            .join(encounter_map, F.col("_event_encounter_key") == F.col("_encounter_key"), "left")
            .select("route_key", F.coalesce("_event_person", "_encounter_person").alias("route_person"))
        )
        return _unique_map(events, "route_key", "route_person", prefix), prefix
    if route_kind == "lookup":
        spec = source_column
        key_type = spec.get("key_type", "long")
        route_keys = rows_df.select(
            F.col(spec["source"]).cast(key_type).alias("_scope_route_key")
        ).where(F.col("_scope_route_key").isNotNull()).distinct()
        lookup = spark.table(spec["table"])
        if spec.get("filter"):
            lookup = lookup.where(F.expr(spec["filter"]))
        values = lookup.select(
            F.col(spec["key"]).cast(key_type).alias("route_key"),
            F.col(spec["person"]).cast("long").alias("route_person"),
        ).join(
            route_keys,
            F.col("route_key") == F.col("_scope_route_key"),
            "left_semi",
        )
        if spec.get("via_encounter"):
            encounter_keys = values.select(
                F.col("route_person").alias("_scope_encounter_key")
            ).where(F.col("_scope_encounter_key").isNotNull()).distinct()
            encounter_map = _unique_map(
                spark.table("4_prod.raw.mill_encounter").select(
                    F.col("ENCNTR_ID").cast("long").alias("encounter_key"),
                    F.col("PERSON_ID").cast("long").alias("encounter_person"),
                ).join(
                    encounter_keys,
                    F.col("encounter_key") == F.col("_scope_encounter_key"),
                    "left_semi",
                ),
                "encounter_key", "encounter_person", "lookup_encounter",
            ).select(
                F.col("_route_key").alias("_encounter_key"),
                F.col("_lookup_encounter_person").alias("_encounter_person"),
            )
            values = values.join(
                encounter_map,
                F.col("route_person") == F.col("_encounter_key"),
                "left",
            ).select("route_key", F.col("_encounter_person").alias("route_person"))
        return _unique_map(values, "route_key", "route_person", prefix), prefix
    if route_kind in {"mrn", "nhs", "mrn_nhs"}:
        route_keys = rows_df.select(
            F.upper(F.trim(F.col(source_column).cast("string"))).alias("_scope_route_key")
        ).where(F.col("_scope_route_key").isNotNull()).distinct()
        identifiers = spark.table("4_prod.bronze.map_patient_identifier")
        predicate = F.lit(True)
        if route_kind != "mrn_nhs":
            predicate = F.upper(F.col("ALIAS_TYPE")) == F.lit(route_kind.upper())
        values = identifiers.where(predicate).select(
            F.upper(F.trim(F.col("ALIAS_VALUE"))).alias("route_key"),
            F.col("PERSON_ID").cast("long").alias("route_person"),
        ).join(
            F.broadcast(route_keys),
            F.col("route_key") == F.col("_scope_route_key"),
            "left_semi",
        )
        return _unique_map(values, "route_key", "route_person", prefix), prefix
    raise ValueError(f"unsupported person route: {route_kind}")


def resolve_persons(rows_df, routes):
    """Apply grouped unique-only routes and fail closed on fan-out/disagreement."""
    resolved = rows_df
    person_columns = []
    ambiguity_columns = []
    for index, (route_kind, source_column) in enumerate(routes):
        prefix = f"route_{index}"
        if route_kind == "direct_person":
            person_column = f"_{prefix}_person"
            resolved = resolved.withColumn(person_column, F.col(source_column).cast("long"))
            person_columns.append(person_column)
            continue
        mapping, prefix = _route_map(spark, rows_df, route_kind, source_column, index)
        mapping = mapping.select(
            F.col("_route_key").alias(f"_{prefix}_key"),
            F.col(f"_{prefix}_person"),
            F.col(f"_{prefix}_person_count"),
        )
        if route_kind == "lookup":
            source_key = F.col(source_column["source"]).cast(
                source_column.get("key_type", "long")
            )
        elif route_kind in {"mrn", "nhs", "mrn_nhs"}:
            source_key = F.upper(F.trim(F.col(source_column).cast("string")))
        else:
            source_key = F.col(source_column).cast("long")
        resolved = resolved.join(mapping, source_key == F.col(f"_{prefix}_key"), "left")
        person_columns.append(f"_{prefix}_person")
        ambiguity_columns.append(
            F.coalesce(F.col(f"_{prefix}_person_count"), F.lit(0)) > 1
        )

    candidates = F.array(*[F.col(column).cast("long") for column in person_columns])
    distinct_candidates = F.array_distinct(F.filter(candidates, lambda value: value.isNotNull()))
    route_ambiguous = F.lit(False)
    for expression in ambiguity_columns:
        route_ambiguous = route_ambiguous | expression
    disagreement = F.size(distinct_candidates) > 1
    resolved = (
        resolved.withColumn(
            "person_id",
            F.when(~route_ambiguous & ~disagreement & (F.size(distinct_candidates) == 1),
                   F.element_at(distinct_candidates, 1)),
        )
        .withColumn(
            "resolution_status",
            F.when(route_ambiguous | disagreement, F.lit("ambiguous"))
            .when(F.col("person_id").isNotNull(), F.lit("resolved"))
            .otherwise(F.lit("unresolved")),
        )
    )
    drop_columns = [column for column in resolved.columns if column.startswith("_route_")]
    return resolved.drop(*drop_columns)


def _latest_fingerprint_refresh():
    row = spark.sql(
        f"""SELECT max(coalesce(last_refresh_ts, finished_at)) AS last_refresh_ts
        FROM {CONTROL_SCHEMA}.engine_progress
        WHERE feed='__fingerprints__' AND lane='refresh' AND status='success'"""
    ).first()
    return row[0] if row and row[0] else datetime(1900, 1, 1, tzinfo=timezone.utc)


def refresh_person_fingerprints(candidate_person_ids=None, include_source_deltas=True):
    """Refresh changed identifiers, or only missing candidate bundles for feed tasks."""
    ensure_control_tables(spark)
    started = datetime.now(timezone.utc)
    last_refresh = _latest_fingerprint_refresh()
    overlap_start = last_refresh - timedelta(days=FINGERPRINT_OVERLAP_DAYS)
    current_identifiers = spark.table(
        f"{CONTROL_SCHEMA}.person_identifier_current"
    ).select("person_id")
    candidate_scope = None
    missing_candidates = None
    if candidate_person_ids is not None:
        candidate_scope = candidate_person_ids.select(
            F.col(candidate_person_ids.columns[0]).cast("long").alias("person_id")
        ).where(F.col("person_id").isNotNull()).distinct()
        missing_candidates = candidate_scope.join(
            current_identifiers, "person_id", "left_anti"
        )
    changed = []
    source_specs = [
        ("4_prod.raw.mill_person_name", "PERSON_ID", "UPDT_DT_TM"),
        ("4_prod.raw.mill_person_alias", "PERSON_ID", "UPDT_DT_TM"),
        ("4_prod.raw.mill_address", "PARENT_ENTITY_ID", "UPDT_DT_TM"),
        ("4_prod.raw.mill_person_person_reltn", "PERSON_ID", "UPDT_DT_TM"),
        ("4_prod.raw.mill_person", "PERSON_ID", "UPDT_DT_TM"),
        ("4_prod.raw.mill_encounter", "PERSON_ID", "UPDT_DT_TM"),
    ]
    if include_source_deltas:
        for table, person_column, update_column in source_specs:
            source = spark.table(table).where(
                F.col(update_column) > F.lit(overlap_start)
            )
            if table.endswith("mill_address"):
                source = source.where(F.col("PARENT_ENTITY_NAME") == "PERSON")
            source = source.select(F.col(person_column).cast("long").alias("person_id"))
            if candidate_scope is not None:
                source = source.join(F.broadcast(candidate_scope), "person_id", "left_semi")
            changed.append(source)
    if changed:
        worklist = changed[0]
        for frame in changed[1:]:
            worklist = worklist.unionByName(frame)
    else:
        worklist = spark.createDataFrame([], "person_id long")
    if missing_candidates is not None:
        worklist = worklist.unionByName(missing_candidates)
    worklist = worklist.where(F.col("person_id").isNotNull()).distinct()
    if not include_source_deltas and worklist.limit(1).count() == 0:
        return 0

    identifiers = with_identity_fingerprint(build_identifier_frame(spark, worklist)).select(
        "person_id", *IDENTITY_VALUE_COLUMNS,
        F.current_timestamp().alias("refreshed_at"),
        F.pmod(F.xxhash64("person_id"), F.lit(WORK_BUCKET_COUNT))
        .cast("int").alias("_anon_bucket"),
    )
    stage = f"{CONTROL_SCHEMA}._stage_identifier_{_safe_name(RUN_ID)}"
    identifiers.write.mode("overwrite").partitionBy("_anon_bucket").saveAsTable(stage)
    _merge_with_retry(
        f"""MERGE INTO {CONTROL_SCHEMA}.person_identifier_current t
        USING {stage} s ON t.person_id = s.person_id AND t._anon_bucket = s._anon_bucket
        WHEN MATCHED AND t.identity_fingerprint <> s.identity_fingerprint THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""",
        "fingerprints",
    )
    count = spark.table(stage).count()
    spark.sql(f"DROP TABLE IF EXISTS {stage}")
    lane = "refresh" if include_source_deltas else "candidates"
    spark.createDataFrame(
        [("__fingerprints__", lane, None, count, RUN_ID, started, datetime.now(timezone.utc),
          datetime.now(timezone.utc) if include_source_deltas else None, "success",
          f"previous_refresh={last_refresh.isoformat()};overlap_days={FINGERPRINT_OVERLAP_DAYS}")],
        "feed string, lane string, cursor string, batch_rows long, run_id string, started_at timestamp, "
        "finished_at timestamp, last_refresh_ts timestamp, status string, detail string",
    ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
    return count


def _text_hash(cfg):
    return F.sha2(
        F.to_json(
            F.struct(*[
                F.coalesce(F.col(column).cast("string"), F.lit("")).alias(column)
                for column in cfg["text_cols"]
            ])
        ),
        256,
    )


def eligible_rows(feed):
    _assert_feed_grain_approved(feed)
    cfg = FEED_REGISTRY[feed]
    source = spark.table(cfg["table"]).where(F.expr(cfg["eligibility"]))
    if _document_context_spec(cfg) is not None:
        return source.where(_document_candidate_predicate(cfg))
    source = resolve_persons(source, cfg["person_routes"])
    fingerprints = spark.table(f"{CONTROL_SCHEMA}.person_identifier_current").select(
        F.col("person_id").alias("_fingerprint_person_id"),
        F.col("identity_fingerprint").alias("_current_identity_fingerprint"),
    )
    source = source.join(
        fingerprints,
        F.col("person_id") == F.col("_fingerprint_person_id"),
        "left",
    ).withColumn("_current_source_text_sha", _text_hash(cfg))
    accepted = list(cfg["accepted_versions"])
    retry_cutoff = F.current_timestamp() - F.expr(
        f"INTERVAL {int(cfg['unresolved_retry_days'])} DAYS"
    )
    eligible = (
        F.col("anon_status").isNull()
        | ~F.col("anon_source_text_sha").eqNullSafe(F.col("_current_source_text_sha"))
        | F.col("anon_redactor_version").isNull()
        | ~F.col("anon_redactor_version").isin(*accepted)
        | _relative_stopword_requeue(cfg)  # RELATIVE_STOPWORDS_V1 (2026-11-30)
        | _markup_requeue(cfg)  # MARKUP_NORMALISE_V1 (2026-12-01)
        | (
            (F.col("anon_status") == "anonymized")
            & ~F.col("anon_identity_fingerprint").eqNullSafe(F.col("_current_identity_fingerprint"))
        )
        | (
            (F.col("anon_status") == "unresolved_person")
            & F.col("anon_processed_at").isNotNull()
            & (F.col("anon_processed_at") < retry_cutoff)
        )
    )
    return source.where(eligible)


def initialize_legacy_blob_state():
    """Attach v2 state to existing blob outputs without re-running redaction."""
    feed = "mill_blob_text"
    cfg = FEED_REGISTRY[feed]
    if "v2-prod-legacy" not in cfg["accepted_versions"]:
        raise RuntimeError("mill_blob_text must explicitly accept v2-prod-legacy")
    source = (
        spark.table(cfg["table"])
        .where(F.expr(cfg["eligibility"]))
        .where(F.col("anon_text").isNotNull() & (F.trim("anon_text") != ""))
        .where(F.col("anon_status").isNull())
    )
    resolved = resolve_persons(source, cfg["person_routes"])
    refresh_person_fingerprints(
        resolved.select("person_id").where(F.col("person_id").isNotNull()),
        include_source_deltas=not SKIP_FINGERPRINT_REFRESH,
    )
    if _deadline_reached():
        return {
            "status": "partial", "stop_reason": "deadline",
            "processed": 0, "batches": 0, "elapsed_seconds": _elapsed_seconds(),
        }
    fingerprints = spark.table(
        f"{CONTROL_SCHEMA}.person_identifier_current"
    ).select(
        F.col("person_id").alias("_fingerprint_person_id"),
        F.col("identity_fingerprint").alias("_current_identity_fingerprint"),
    )
    work_stage = (
        resolved.join(
            fingerprints,
            F.col("person_id") == F.col("_fingerprint_person_id"),
            "left",
        )
        .withColumn("_current_source_text_sha", _text_hash(cfg))
        .withColumn("_anon_lane", F.lit("legacy"))
        .withColumn("_row_key", _row_key_json(cfg))
        .withColumn(
            "_anon_work_bucket",
            F.pmod(
                F.xxhash64(*[F.col(column) for column in cfg["key_cols"]]),
                F.lit(WORK_BATCH_BUCKET_COUNT),
            ).cast("int"),
        )
    )
    stage = f"{CONTROL_SCHEMA}._work_legacy_blob_{_safe_name(RUN_ID)}"
    work_stage.write.mode("overwrite").partitionBy("_anon_work_bucket").saveAsTable(stage)
    processed = 0
    batches = 0
    stop_reason = None
    try:
        worklist = spark.table(stage)
        groups = _bucket_groups(
            worklist,
            lane="legacy",
            target_items=int(cfg["legacy_state_batch_rows"]),
            target_rows=int(cfg["legacy_state_batch_rows"]),
            target_text_chars=None,
            text_columns=[],
        )
        for group in groups:
            if batches >= MAX_BATCHES:
                stop_reason = "max_batches"
                break
            if _deadline_reached():
                stop_reason = "deadline"
                break
            started = datetime.now(timezone.utc)
            bucket_ids = group["bucket_ids"]
            batch = worklist.where(F.col("_anon_work_bucket").isin(bucket_ids)).select(
                *cfg["key_cols"],
                F.lit("anonymized").alias("anon_status"),
                F.lit("v2-prod-legacy").alias("anon_redactor_version"),
                F.col("_current_source_text_sha").alias("anon_source_text_sha"),
                F.col("_current_identity_fingerprint")
                 .alias("anon_identity_fingerprint"),
                F.lit(None).cast("string").alias("anon_context_fingerprint"),
                F.lit(None).cast("long").alias("anon_redaction_count"),
                F.current_timestamp().alias("anon_processed_at"),
            )
            batch_stage = (
                f"{CONTROL_SCHEMA}._stage_legacy_blob_{_safe_name(RUN_ID)}"
            )
            batch.write.mode("overwrite").saveAsTable(batch_stage)
            staged = spark.table(batch_stage)
            metrics = staged.agg(
                F.count("*").alias("rows"),
                F.countDistinct(F.struct(*[
                    F.col(column) for column in cfg["key_cols"]
                ])).alias("distinct_rows"),
            ).first()
            if int(metrics.rows) != int(metrics.distinct_rows):
                raise AssertionError("legacy blob state batch contains duplicate keys")
            join_clause = " AND ".join(
                f"t.`{column}` <=> s.`{column}`" for column in cfg["key_cols"]
            )
            update_clause = ", ".join(
                f"t.`{column}` = s.`{column}`" for column in STATE_COLS
            )
            result = _merge_with_retry(
                f"MERGE INTO {cfg['table']} t USING {batch_stage} s ON {join_clause} "
                f"WHEN MATCHED AND t.anon_status IS NULL THEN UPDATE SET {update_clause}",
                "legacy_blob_state",
            )
            merge_result = result.asDict(recursive=True)
            updated = int(merge_result["num_updated_rows"])
            if updated != int(metrics.rows):
                verification = _verify_merged_batch(
                    cfg, batch_stage, STATE_COLS, int(metrics.rows)
                )
                _accept_verified_merge_metric_mismatch(
                    "legacy_blob_state", merge_result, verification
                )
                updated = int(metrics.rows)
            processed += updated
            batches += 1
            spark.sql(f"DROP TABLE IF EXISTS {batch_stage}")
            spark.createDataFrame(
                [(feed, "legacy", json.dumps(bucket_ids), updated, RUN_ID, started,
                  datetime.now(timezone.utc), None, "success", None)],
                "feed string, lane string, cursor string, batch_rows long, run_id string, "
                "started_at timestamp, finished_at timestamp, last_refresh_ts timestamp, "
                "status string, detail string",
            ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
        has_more = batches < len(groups)
        return {
            "status": "partial" if has_more else "success",
            "stop_reason": stop_reason,
            "processed": processed,
            "batches": batches,
            "total_groups": len(groups),
            "elapsed_seconds": _elapsed_seconds(),
        }
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {stage}")

REDACTION_RESULT_SCHEMA = StructType(
    [
        StructField("texts", ArrayType(StringType()), True),
        StructField("redaction_count", LongType(), False),
        StructField("success", BooleanType(), False),
        StructField("error_detail", StringType(), True),
    ]
)


def _plain_for_redaction(value):
    """MARKUP_NORMALISE_V1: the source text as plain text for the matcher. A value that is only control characters becomes ""
    (not NULL): a NULL output for a present source would be re-queued as missing on every run."""
    if value is None:
        return None
    plain = to_plain_text(value)
    return "" if plain is None else plain


def _redact_row(texts, text_modes, first_names, middle_names, last_names, nickname_tokens,
                aliases, relatives, informants, addresses, dob):
    try:
        output, total = [], 0
        for value, text_mode in zip(texts or [], text_modes or []):
            if text_mode != "json_string_leaves":
                value = _plain_for_redaction(value)  # MARKUP_NORMALISE_V1: RTF/HL7/HTML -> plain text before redaction
            redact_fn = (
                redact_variant_json
                if text_mode == "json_string_leaves"
                else redact_with_count
            )
            redacted, count = redact_fn(
                value,
                list(first_names or []) + list(nickname_tokens or []),
                middle_names or [],
                last_names or [],
                dob,
                addresses or [],
                aliases or [],
                relatives or [],
                informants or [],
                DEFAULT_WHITELIST,
            )
            output.append(redacted)
            total += count
        return output, total, True, None
    except Exception as exc:
        return None, 0, False, f"{type(exc).__name__}: {exc}"[:4000]


redact_row_udf = F.udf(_redact_row, REDACTION_RESULT_SCHEMA)


def _row_key_json(cfg):
    return F.to_json(F.struct(*[F.col(column).alias(column) for column in cfg["key_cols"]]))


def _prepare_resolved(feed, rows):
    cfg = FEED_REGISTRY[feed]
    identity = spark.table(f"{CONTROL_SCHEMA}.person_identifier_current").select(
        "person_id", *IDENTITY_VALUE_COLUMNS, "_anon_bucket"
    )
    enriched = rows.join(identity, ["person_id", "_anon_bucket"], "inner")
    texts = F.array(*[F.col(column).cast("string") for column in cfg["text_cols"]])
    text_modes = F.array(*[
        F.lit(cfg.get("text_modes", {}).get(column, "scalar"))
        for column in cfg["text_cols"]
    ])
    redacted = enriched.withColumn(
        "_redacted",
        redact_row_udf(
            texts, text_modes, "first_names", "middle_names", "last_names", "nickname_tokens",
            "aliases", "relatives", "informants", "addresses", "dob",
        ),
    )
    output = redacted
    for index, anon_column in enumerate(cfg["text_cols"].values(), 1):
        output = output.withColumn(
            anon_column,
            F.when(F.col("_redacted.success"), F.element_at("_redacted.texts", index)),
        )
    return output.select(
        *cfg["key_cols"],
        *cfg["text_cols"].values(),
        F.when(F.col("_redacted.success"), F.lit("anonymized")).otherwise(F.lit("failed")).alias("anon_status"),
        F.lit(REDACTOR_VERSION).alias("anon_redactor_version"),
        F.col("_current_source_text_sha").alias("anon_source_text_sha"),
        F.col("identity_fingerprint").alias("anon_identity_fingerprint"),
        F.lit(None).cast("string").alias("anon_context_fingerprint"),
        F.col("_redacted.redaction_count").cast("long").alias("anon_redaction_count"),
        F.current_timestamp().alias("anon_processed_at"),
        F.col("_redacted.error_detail").alias("_error_detail"),
    )


def _prepare_unresolved(feed, rows):
    cfg = FEED_REGISTRY[feed]
    output = rows
    for anon_column in cfg["text_cols"].values():
        output = output.withColumn(anon_column, F.lit(None).cast("string"))
    return output.select(
        *cfg["key_cols"],
        *cfg["text_cols"].values(),
        F.lit("unresolved_person").alias("anon_status"),
        F.lit(REDACTOR_VERSION).alias("anon_redactor_version"),
        F.col("_current_source_text_sha").alias("anon_source_text_sha"),
        F.lit(None).cast("string").alias("anon_identity_fingerprint"),
        F.lit(None).cast("string").alias("anon_context_fingerprint"),
        F.lit(0).cast("long").alias("anon_redaction_count"),
        F.current_timestamp().alias("anon_processed_at"),
        F.lit(None).cast("string").alias("_error_detail"),
    )


def _state_hash_columns(cfg):
    """Columns whose values make up a row's published anonymisation state (order matters for the hash)."""
    return [*cfg["text_cols"].values(), "anon_status", "anon_redactor_version", "anon_source_text_sha",
            "anon_context_fingerprint", "anon_redaction_count", "anon_identity_fingerprint"]


def _published_state_hash(cfg, prefix=""):
    """sha256 of a row's published state; `prefix` reads the same columns under another name (e.g. '_t_')."""
    return F.sha2(F.to_json(F.struct(*[F.col(f"{prefix}{c}").alias(c) for c in _state_hash_columns(cfg)])), 256)


def _acked_fingerprints(feed):
    """Per row key: the fingerprint a run checked without a rewrite, and the row state it was checked on."""
    return (
        spark.table(f"{CONTROL_SCHEMA}.anon_fingerprint_ack")
        .where(F.col("feed") == feed)
        .select(
            F.col("row_key").alias("_row_key"),
            F.col("identity_fingerprint").alias("_acked_identity_fingerprint"),
            F.col("state_hash").alias("_acked_state_hash"),
        )
    )


def _ack_unchanged_outputs(feed, cfg, stage, update_columns):
    """Acknowledge, instead of rewriting, staged rows whose published output is unchanged.

    ANON_FINGERPRINT_ACK_V1 (2026-10-18): identity-bundle changes re-redact every text row of the person, which is
    correct, but 88% of those rows (2026-10-18: 182,569 of 207,990) came out byte-identical with only
    anon_identity_fingerprint moved, and each wide row was rewritten. Such rows now get an acknowledgement bound to
    the row's exact published state (state_hash). Any later rewrite of the row changes that state and voids the
    acknowledgement. Everything else is merged as before. Returns (stage table to MERGE, its row count).
    """
    staged = spark.table(stage)
    keys = list(cfg["key_cols"])
    compared = [c for c in update_columns if c not in ("anon_identity_fingerprint", "anon_processed_at")]
    current = spark.table(cfg["table"]).select(
        *keys, *[F.col(c).alias(f"_t_{c}") for c in [*compared, "anon_identity_fingerprint"]]
    )
    same_output = F.lit(True)
    for column in compared:
        same_output = same_output & F.col(column).eqNullSafe(F.col(f"_t_{column}"))
    unchanged = (
        staged.join(current, keys, "inner")
        .where(
            F.col("_error_detail").isNull()
            & (F.col("anon_status") == "anonymized")
            & same_output
            & ~F.col("anon_identity_fingerprint").eqNullSafe(F.col("_t_anon_identity_fingerprint"))
        )
        .select(*keys, "anon_identity_fingerprint", _published_state_hash(cfg, "_t_").alias("state_hash"))
    )
    ack_stage = f"{stage}_ack"
    unchanged.write.mode("overwrite").saveAsTable(ack_stage)
    acked = spark.table(ack_stage)
    if acked.limit(1).count() == 0:
        spark.sql(f"DROP TABLE IF EXISTS {ack_stage}")
        return stage, int(staged.count())
    ack_rows = f"{stage}_ack_rows"
    acked.select(
        F.lit(feed).alias("feed"),
        _row_key_json(cfg).alias("row_key"),
        F.col("anon_identity_fingerprint").alias("identity_fingerprint"),
        F.col("state_hash"),
        F.current_timestamp().alias("acked_at"),
        F.lit(RUN_ID).alias("run_id"),
    ).write.mode("overwrite").saveAsTable(ack_rows)
    _merge_with_retry(
        f"MERGE INTO {CONTROL_SCHEMA}.anon_fingerprint_ack t USING {ack_rows} s "
        "ON t.feed = s.feed AND t.row_key = s.row_key "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        f"{feed}:ack",
    )
    write_stage = f"{stage}_write"
    staged.join(acked.select(*keys), keys, "left_anti").write.mode("overwrite").saveAsTable(write_stage)
    write_rows = int(spark.table(write_stage).count())
    for table in (ack_stage, ack_rows):
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    return write_stage, write_rows


def merge_batch(feed, output, lane, cursor, started_at):
    cfg = FEED_REGISTRY[feed]
    stage = f"{CONTROL_SCHEMA}._stage_{_safe_name(feed)}_{_safe_name(RUN_ID)}_{lane}"
    output.select(
        *cfg["key_cols"], *cfg["text_cols"].values(), *STATE_COLS, "_error_detail"
    ).write.mode("overwrite").saveAsTable(stage)
    staged = spark.table(stage)
    batch_metrics = staged.agg(
        F.count("*").alias("rows"),
        F.countDistinct(F.struct(*[F.col(column) for column in cfg["key_cols"]]))
        .alias("distinct_rows"),
        F.count_if(F.col("_error_detail").isNotNull()).alias("error_rows"),
    ).first()
    batch_rows = int(batch_metrics.rows)
    if batch_rows != int(batch_metrics.distinct_rows):
        spark.sql(f"DROP TABLE IF EXISTS {stage}")
        raise AssertionError(
            f"grain violation in batch: {batch_rows - int(batch_metrics.distinct_rows)} "
            "duplicate keys"
        )
    join_clause = " AND ".join(f"t.`{column}` <=> s.`{column}`" for column in cfg["key_cols"])
    update_columns = list(cfg["text_cols"].values()) + STATE_COLS
    update_clause = ", ".join(f"t.`{column}` = s.`{column}`" for column in update_columns)
    write_stage, write_rows = _ack_unchanged_outputs(feed, cfg, stage, update_columns)
    if write_rows:
        result = _merge_with_retry(
            f"MERGE INTO {cfg['table']} t USING {write_stage} s ON {join_clause} "
            f"WHEN MATCHED THEN UPDATE SET {update_clause}",
            f"{feed}:{lane}",
        )
        merge_result = result.asDict(recursive=True)
        updated = int(merge_result["num_updated_rows"])
        if updated != write_rows:
            verification = _verify_merged_batch(
                cfg, write_stage, update_columns, write_rows
            )
            _accept_verified_merge_metric_mismatch(
                f"{feed}:{lane}", merge_result, verification
            )
    if write_stage != stage:
        spark.sql(f"DROP TABLE IF EXISTS {write_stage}")
    errors = staged.where(F.col("_error_detail").isNotNull()).select(
        F.lit(feed).alias("feed"),
        F.lit(RUN_ID).alias("run_id"),
        _row_key_json(cfg).alias("row_key"),
        F.col("_error_detail").alias("error_detail"),
        F.current_timestamp().alias("recorded_at"),
    )
    if int(batch_metrics.error_rows):
        errors.write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_errors")
    spark.sql(f"DROP TABLE IF EXISTS {stage}")

    spark.createDataFrame(
        [(feed, lane, cursor, batch_rows, RUN_ID, started_at, datetime.now(timezone.utc),
          None, "success", None)],
        "feed string, lane string, cursor string, batch_rows long, run_id string, started_at timestamp, "
        "finished_at timestamp, last_refresh_ts timestamp, status string, detail string",
    ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
    return batch_rows


def _bucket_groups(
    worklist,
    lane,
    target_items,
    target_rows,
    target_text_chars,
    text_columns,
):
    """Pack fine deterministic buckets while enforcing persons, rows and text caps."""
    count_column = "person_id" if lane == "resolved" else "_row_key"
    text_chars = F.lit(0).cast("long")
    for column in text_columns:
        text_chars = text_chars + F.coalesce(
            F.length(F.col(column).cast("string")).cast("long"), F.lit(0)
        )
    counts = (
        worklist.where(F.col("_anon_lane") == lane)
        .groupBy("_anon_work_bucket")
        .agg(
            F.countDistinct(count_column).alias("items"),
            F.count("*").alias("rows"),
            F.sum(text_chars).alias("text_chars"),
        )
        .orderBy("_anon_work_bucket")
        .collect()
    )
    item_cap = int(target_items)
    row_cap = int(target_rows) if target_rows is not None else 2 ** 63 - 1
    char_cap = (
        int(target_text_chars) if target_text_chars is not None else 2 ** 63 - 1
    )
    groups = []
    current = []
    current_items = current_rows = current_chars = 0
    for row in counts:
        bucket_id = int(row._anon_work_bucket)
        bucket_items = int(row.items)
        bucket_rows = int(row.rows)
        bucket_chars = int(row.text_chars or 0)
        if bucket_items > item_cap or bucket_rows > row_cap or bucket_chars > char_cap:
            raise RuntimeError(
                "ANON_BUCKET_TOO_LARGE: "
                f"lane={lane}, bucket={bucket_id}, items={bucket_items}/{item_cap}, "
                f"rows={bucket_rows}/{row_cap}, text_chars={bucket_chars}/{char_cap}; "
                "increase WORK_BATCH_BUCKET_COUNT before processing"
            )
        would_exceed = current and (
            current_items + bucket_items > item_cap
            or current_rows + bucket_rows > row_cap
            or current_chars + bucket_chars > char_cap
        )
        if would_exceed:
            groups.append({
                "bucket_ids": current,
                "items": current_items,
                "rows": current_rows,
                "text_chars": current_chars,
            })
            current = []
            current_items = current_rows = current_chars = 0
        current.append(bucket_id)
        current_items += bucket_items
        current_rows += bucket_rows
        current_chars += bucket_chars
    if current:
        groups.append({
            "bucket_ids": current,
            "items": current_items,
            "rows": current_rows,
            "text_chars": current_chars,
        })
    return groups


def _anon_output_missing_for_present_source(cfg):
    """Only flag a NULL anon output when its corresponding source carries text."""
    anon_output_null = F.lit(False)
    for source_column, anon_column in cfg["text_cols"].items():
        source_present = (
            F.coalesce(F.trim(F.col(source_column).cast("string")), F.lit(""))
            != F.lit("")
        )
        anon_output_null = anon_output_null | (
            source_present & F.col(anon_column).isNull()
        )
    return anon_output_null


def _relative_stopword_requeue(cfg):
    """RELATIVE_STOPWORDS_V1 (2026-11-30): rows anonymised before v3.4 whose output carries a relative or informant redaction.

    v3.4 only stops placeholder and relationship words being redacted as relatives' or informants' names, so a row
    can come out different only where an earlier version wrote [[RELATIVE NAME]] or [[INFORMANT NAME]]; only those
    rows are redone. A redone row is rewritten with v3.4 (the version is part of the compared output), so it is
    never re-queued. Rows with a redaction count of 0 are skipped before any text is read.
    """
    carries = F.lit(False)
    for anon_column in cfg["text_cols"].values():
        text = F.col(anon_column).cast("string")
        carries = carries | F.coalesce(
            text.contains("[[RELATIVE NAME]]") | text.contains("[[INFORMANT NAME]]"), F.lit(False)
        )
    return (
        (F.col("anon_status") == "anonymized")
        & ~F.col("anon_redaction_count").eqNullSafe(F.lit(0))  # 0 = nothing redacted; NULL (legacy) is read
        & ~F.coalesce(F.col("anon_redactor_version").isin("v3.4", "v3.5"), F.lit(False))  # MARKUP_NORMALISE_V1: v3.5 keeps the fix
        & carries
    )


# ANON_PLAN_ONCE_V1 (2026-12-06): a literal prefilter in front of MARKUP_SNIFF_REGEX.
# The sniff ran on the source text of every anonymised row below v3.5 (277M mill_blob_text rows) while planning.
# Every alternative of the regex needs one of four things in the text:
#   [\x00-\x08\x0B\x0C\x0E-\x1F]                               one of those control characters
#   \{\\rtf   and   \\(X..|[TSREFHN]|\.(br|sp|..)...)\\         a backslash
#   </?[A-Za-z][A-Za-z0-9]{0,9}(...)?/?>   and   <[?!][A-Za-z]   a "<"
#   &(#[0-9]..|#[xX]..|[A-Za-z]..);                              an "&"
# A text with none of them cannot match, so the regex only runs on texts that have one. The prefilter is derived
# from this exact regex text; if Anon__markup_text ever changes the regex, the plain sniff is used instead.
_MARKUP_SNIFF_REGEX_ANALYSED = (
    r"[\x00-\x08\x0B\x0C\x0E-\x1F]"
    r"|\{\\rtf"
    r"|\\(X[0-9A-Fa-f]{2,}|[TSREFHN]|\.(br|sp|in|ti|fi|nf|ce|sk)[^\\]{0,6})\\"
    r"|</?[A-Za-z][A-Za-z0-9]{0,9}(\s[^<>]{0,4000})?/?>"
    r"|<[?!][A-Za-z]"
    r"|&(#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});"
)
_MARKUP_CONTROL_CHARACTER = r"[\x00-\x08\x0B\x0C\x0E-\x1F]"  # the regex's first alternative, unchanged
_MARKUP_PREFILTER_ACTIVE = MARKUP_SNIFF_REGEX == _MARKUP_SNIFF_REGEX_ANALYSED
if not _MARKUP_PREFILTER_ACTIVE:
    print("ANON_PLAN_ONCE_V1: MARKUP_SNIFF_REGEX is not the analysed regex; markup prefilter off (plain sniff)")


def _markup_prefilter(text):
    """Necessary condition for text.rlike(MARKUP_SNIFF_REGEX): a backslash, "<", "&" or a sniffed control character.

    Three literal substring tests first; the one-character-class regex only runs on texts with none of the three.
    """
    return (
        text.contains("\\")
        | text.contains("<")
        | text.contains("&")
        | text.rlike(_MARKUP_CONTROL_CHARACTER)
    )


def _markup_sniff(text):
    """coalesce(text rlike MARKUP_SNIFF_REGEX, false), with the regex evaluated only where _markup_prefilter holds.

    The same value on every row as the plain sniff (a NULL text gives False). CASE, not AND, so the regex is never
    evaluated for a row the prefilter rules out.
    """
    plain_sniff = F.coalesce(text.rlike(MARKUP_SNIFF_REGEX), F.lit(False))
    if not _MARKUP_PREFILTER_ACTIVE:
        return plain_sniff
    return F.when(F.coalesce(_markup_prefilter(text), F.lit(False)), plain_sniff).otherwise(F.lit(False))


def _markup_requeue(cfg):
    """MARKUP_NORMALISE_V1 (2026-12-01): rows anonymised before v3.5 whose source text carries document markup.

    v3.5 converts RTF, HL7 escapes, HTML/XML and entities to plain text before redaction, so only rows whose source
    matches MARKUP_SNIFF_REGEX can come out different; only those are redone, once (the version is part of the
    compared output). JSON-leaf texts are not converted and never queued. Plain-text rows keep their version.
    """
    has_markup = F.lit(False)
    for source_column in cfg["text_cols"]:
        if cfg.get("text_modes", {}).get(source_column, "scalar") == "json_string_leaves":
            continue
        has_markup = has_markup | _markup_sniff(F.col(source_column).cast("string"))  # ANON_PLAN_ONCE_V1
    return (
        (F.col("anon_status") == "anonymized")
        & ~F.col("anon_redactor_version").eqNullSafe(F.lit(REDACTOR_VERSION))
        & has_markup
    )


def _cheap_candidate_predicate(cfg):
    """Source-column-only test for rows that may need work."""
    accepted = list(cfg["accepted_versions"])
    retry_cutoff = F.current_timestamp() - F.expr(
        f"INTERVAL {int(cfg['unresolved_retry_days'])} DAYS"
    )
    anon_output_null = _anon_output_missing_for_present_source(cfg)
    return (
        F.col("anon_status").isNull()
        | F.col("anon_processed_at").isNull()
        | F.col("anon_redactor_version").isNull()
        | ~F.col("anon_redactor_version").isin(*accepted)
        | _relative_stopword_requeue(cfg)  # RELATIVE_STOPWORDS_V1 (2026-11-30)
        | _markup_requeue(cfg)  # MARKUP_NORMALISE_V1 (2026-12-01)
        | ((F.col("anon_status") == "anonymized") & anon_output_null)
        | (
            (F.col("anon_status") == "unresolved_person")
            & (F.col("anon_processed_at") < retry_cutoff)
        )
        | (F.col(cfg["priority_col"]).cast("timestamp") > F.col("anon_processed_at"))
    )


def _drift_watermark(feed):
    row = spark.sql(
        f"""SELECT max(last_refresh_ts) FROM {CONTROL_SCHEMA}.engine_progress
        WHERE feed='{feed}' AND lane='drift' AND status='success'"""
    ).first()
    # On first adoption, start from the latest global fingerprint refresh. Using
    # 1900 would classify every already-anonymized row as drift; with a cap, the
    # newest rows would be selected repeatedly and the watermark could never advance.
    return row[0] if row and row[0] else _latest_fingerprint_refresh()


def _record_drift_watermark(feed, through):
    spark.createDataFrame(
        [(feed, "drift", None, None, RUN_ID, through, datetime.now(timezone.utc),
          through, "success", f"overlap_days={DRIFT_OVERLAP_DAYS}")],
        "feed string, lane string, cursor string, batch_rows long, run_id string, "
        "started_at timestamp, finished_at timestamp, last_refresh_ts timestamp, "
        "status string, detail string",
    ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")


def _encounters_of(persons):
    """Encounters of the given persons: columns _e (encounter id) and _p (its person id)."""
    return (
        spark.table("4_prod.raw.mill_encounter")
        .select(
            F.col("ENCNTR_ID").cast("long").alias("_e"),
            F.col("PERSON_ID").cast("long").alias("_p"),
        )
        .join(persons, F.col("_p") == F.col("person_id"), "left_semi")
    )


def _rows_for_persons(cfg, source, persons, with_person=False):
    """Return feed rows belonging to persons through any declared route.

    with_person=True (ANON_DRIFT_SETTLE_V1) returns one row per (feed row, matched person) with that person in
    `_matched_person_id`, so a caller can check the row against the person it was reached through. The route joins
    run from the persons' side as before, so no row-key set is broadcast.
    """
    matches = None
    for route_kind, spec in cfg["person_routes"]:
        # Each route builds `keys` with the feed-side key `_k` and the person it belongs to `_kp`.
        if route_kind == "direct_person":
            keys = persons.select(F.col("person_id").alias("_k"), F.col("person_id").alias("_kp"))
            condition = F.col(spec).cast("long") == F.col("_k")
        elif route_kind == "encounter":
            keys = _encounters_of(persons).select(F.col("_e").alias("_k"), F.col("_p").alias("_kp"))
            condition = F.col(spec).cast("long") == F.col("_k")
        elif route_kind == "mill_event":
            events = spark.table("4_prod.raw.mill_clinical_event").select(
                F.col("EVENT_ID").cast("long").alias("_k"),
                F.col("PERSON_ID").cast("long").alias("_p"),
                F.col("ENCNTR_ID").cast("long").alias("_e"),
            )
            by_person = events.join(
                persons, F.col("_p") == F.col("person_id"), "left_semi"
            ).select("_k", F.col("_p").alias("_kp"))
            by_encounter = events.drop("_p").join(
                _encounters_of(persons), "_e", "inner"
            ).select("_k", F.col("_p").alias("_kp"))
            keys = by_person.unionByName(by_encounter)
            condition = F.col(spec).cast("long") == F.col("_k")
        elif route_kind == "lookup":
            key_type = spec.get("key_type", "long")
            lookup = spark.table(spec["table"])
            if spec.get("filter"):
                lookup = lookup.where(F.expr(spec["filter"]))
            if spec.get("via_encounter"):
                lookup = lookup.join(
                    _encounters_of(persons),
                    F.col(spec["person"]).cast("long") == F.col("_e"),
                    "inner",
                )
                person_of_key = F.col("_p")
            else:
                person_keys = persons.select(
                    F.col("person_id").alias("_wanted_person_id")
                )
                lookup = lookup.join(
                    person_keys,
                    F.col(spec["person"]).cast("long") == F.col("_wanted_person_id"),
                    "inner",
                )
                person_of_key = F.col("_wanted_person_id")
            keys = lookup.select(F.col(spec["key"]).cast(key_type).alias("_k"), person_of_key.alias("_kp"))
            condition = F.col(spec["source"]).cast(key_type) == F.col("_k")
        elif route_kind in {"mrn", "nhs", "mrn_nhs"}:
            identifiers = spark.table("4_prod.bronze.map_patient_identifier")
            if route_kind != "mrn_nhs":
                identifiers = identifiers.where(
                    F.upper(F.col("ALIAS_TYPE")) == F.lit(route_kind.upper())
                )
            keys = identifiers.join(
                persons,
                F.col("PERSON_ID").cast("long") == F.col("person_id"),
                "left_semi",
            ).select(F.upper(F.trim(F.col("ALIAS_VALUE"))).alias("_k"),
                     F.col("PERSON_ID").cast("long").alias("_kp"))
            condition = F.upper(F.trim(F.col(spec).cast("string"))) == F.col("_k")
        else:
            raise ValueError(f"unsupported person route: {route_kind}")
        if with_person:
            subset = (
                source.join(keys.distinct(), condition, "inner")
                .withColumn("_matched_person_id", F.col("_kp"))
                .drop("_k", "_kp")
            )
        else:
            subset = source.join(keys.select("_k").distinct(), condition, "left_semi")
        matches = subset if matches is None else matches.unionByName(subset)
    if with_person:
        return matches.dropDuplicates([*cfg["key_cols"], "_matched_person_id"])
    return matches.dropDuplicates(cfg["key_cols"])


def _drift_rows(feed, cfg, source):
    """Anonymized rows of persons whose identifier bundle changed since the watermark, not yet settled for it.

    ANON_DRIFT_SETTLE_V1 (2026-11-28). Before this, every anonymized row of a changed person stayed drift until the
    feed's drift watermark moved, and the watermark moves only when all drift fits inside the work cap. Rows a run
    had already re-checked (rewritten, or acknowledged in anon_fingerprint_ack, which leaves anon_processed_at as it
    was) were picked again by the next run, first in the slice. mill_blob_text sat at 37.5M drift rows from
    2026-09-14: each capped run re-inspected the same top rows and anonymised almost nothing.

    A row is settled for its person's current bundle when its own anon_identity_fingerprint is that bundle's
    fingerprint, or when an acknowledgement holds that fingerprint for the row's exact published state: the same
    test run_feed applies in needs_work. Settled rows are left out here, so each run's drift slice is real work and
    the drift set shrinks run by run until it fits the cap and the watermark moves. A row reached through more than
    one changed person is drift unless it is settled for every one of them (fails closed; resolution then decides).
    """
    anonymized = source.where(F.col("anon_status") == "anonymized")
    if anonymized.limit(1).count() == 0:
        return anonymized.limit(0)
    since = _drift_watermark(feed) - timedelta(days=DRIFT_OVERLAP_DAYS)
    changed = (
        spark.table(f"{CONTROL_SCHEMA}.person_identifier_current")
        .where(F.col("refreshed_at") > F.lit(since))
        .select("person_id")
    )
    if changed.limit(1).count() == 0:
        return anonymized.limit(0)
    pairs = _rows_for_persons(cfg, anonymized, changed, with_person=True)
    return _unsettled_drift(feed, cfg, pairs).drop("_matched_person_id").dropDuplicates(cfg["key_cols"])


def _unsettled_drift(feed, cfg, pairs):
    """The (row, matched person) pairs whose published identity is not settled for that person's current bundle."""
    current = spark.table(f"{CONTROL_SCHEMA}.person_identifier_current").select(
        F.col("person_id").alias("_matched_person_id"),
        F.col("identity_fingerprint").alias("_drift_current_fingerprint"),
    )
    checked = (
        pairs.join(current, "_matched_person_id", "left")
        .withColumn("_row_key", _row_key_json(cfg))
        .join(_acked_fingerprints(feed), "_row_key", "left")
    )
    # CASE, not OR: the state hash reads the wide text columns, so compute it only for rows with a matching ack.
    settled = (
        F.when(F.col("anon_identity_fingerprint").eqNullSafe(F.col("_drift_current_fingerprint")), F.lit(True))
        .when(
            F.col("_acked_identity_fingerprint").eqNullSafe(F.col("_drift_current_fingerprint"))
            & F.col("_acked_identity_fingerprint").isNotNull(),
            F.coalesce(F.col("_acked_state_hash") == _published_state_hash(cfg), F.lit(False)),
        )
        .otherwise(F.lit(False))
    )
    # A person with no current bundle (NULL fingerprint) never settles a row: resolution decides it in the slice.
    settled = settled & F.col("_drift_current_fingerprint").isNotNull()
    return checked.where(~settled).drop(
        "_drift_current_fingerprint", "_row_key", "_acked_identity_fingerprint", "_acked_state_hash"
    )


def touch_rows(feed, rows):
    """Advance anon_processed_at for inspected rows whose text and identity are unchanged."""
    cfg = FEED_REGISTRY[feed]
    started_at = datetime.now(timezone.utc)
    stage = f"{CONTROL_SCHEMA}._stage_{_safe_name(feed)}_{_safe_name(RUN_ID)}_touch"
    rows.select(*cfg["key_cols"]).write.mode("overwrite").saveAsTable(stage)
    touched = int(spark.table(stage).count())
    if touched:
        join_clause = " AND ".join(
            f"t.`{column}` <=> s.`{column}`" for column in cfg["key_cols"]
        )
        result = _merge_with_retry(
            f"MERGE INTO {cfg['table']} t USING {stage} s ON {join_clause} "
            "WHEN MATCHED THEN UPDATE SET t.anon_processed_at = current_timestamp()",
            f"{feed}:touch",
        )
        if int(result["num_updated_rows"]) != touched:
            raise AssertionError(
                f"touch fan-out/miss: {result['num_updated_rows']} != {touched}"
            )
    spark.sql(f"DROP TABLE IF EXISTS {stage}")
    spark.createDataFrame(
        [(feed, "touch", None, touched, RUN_ID, started_at,
          datetime.now(timezone.utc), None, "success", None)],
        "feed string, lane string, cursor string, batch_rows long, run_id string, "
        "started_at timestamp, finished_at timestamp, last_refresh_ts timestamp, "
        "status string, detail string",
    ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
    return touched


def _adaptive_work_bucket_count(row_count):
    """Keep work-stage partitions useful for both bounded tests and full backlog runs."""
    wanted = max(
        MIN_WORK_BATCH_BUCKET_COUNT,
        int(math.ceil(max(int(row_count), 1) / TARGET_ROWS_PER_WORK_BUCKET)),
    )
    power_of_two = 1 << (wanted - 1).bit_length()
    return min(WORK_BATCH_BUCKET_COUNT, power_of_two)


def _bucket_cursor(bucket_ids):
    """Compact audit cursor; processing never resumes from the verbose bucket list."""
    return json.dumps({
        "bucket_count": len(bucket_ids),
        "first_bucket": min(bucket_ids) if bucket_ids else None,
        "last_bucket": max(bucket_ids) if bucket_ids else None,
    }, sort_keys=True)


def _document_context_spec(cfg):
    for route_kind, route_spec in cfg.get("person_routes", []):
        if route_kind == "document_context":
            return route_spec
    return None


def _empty_string_array():
    return F.expr("cast(array() as array<string>)")


def _empty_date_array():
    return F.expr("cast(array() as array<date>)")


def _clean_string_array(columns):
    if not columns:
        return _empty_string_array()
    return F.array_distinct(
        F.filter(
            F.array(*[F.trim(F.col(column).cast("string")) for column in columns]),
            lambda value: value.isNotNull() & (value != F.lit("")),
        )
    )


def _clean_date_array(columns):
    if not columns:
        return _empty_date_array()
    return F.array_distinct(
        F.filter(
            F.array(*[F.to_date(F.col(column)) for column in columns]),
            lambda value: value.isNotNull(),
        )
    )


def _union_arrays(expressions, empty):
    result = empty
    for expression in expressions:
        result = F.array_union(result, F.coalesce(expression, empty))
    return result


def _context_source_aggregate(source_spec, prefix):
    source = spark.table(source_spec["table"])
    names = _clean_string_array(source_spec.get("names", []))
    aliases = _clean_string_array(
        source_spec.get("identifiers", [])
        + source_spec.get("postcodes", [])
        + source_spec.get("addresses", [])
    )
    dobs = _clean_date_array(source_spec.get("dobs", []))
    selected = source.select(
        F.col(source_spec["key"]).cast("string").alias("_context_key"),
        names.alias(f"_{prefix}_names"),
        aliases.alias(f"_{prefix}_aliases"),
        dobs.alias(f"_{prefix}_dobs"),
        *(
            [F.col(source_spec["person_col"]).cast("long").alias(f"_{prefix}_person_id")]
            if source_spec.get("person_col")
            else []
        ),
    )
    aggregates = [
        F.array_distinct(F.flatten(F.collect_list(f"_{prefix}_names"))).alias(
            f"_{prefix}_names"
        ),
        F.array_distinct(F.flatten(F.collect_list(f"_{prefix}_aliases"))).alias(
            f"_{prefix}_aliases"
        ),
        F.array_distinct(F.flatten(F.collect_list(f"_{prefix}_dobs"))).alias(
            f"_{prefix}_dobs"
        ),
    ]
    if source_spec.get("person_col"):
        aggregates.append(
            F.array_sort(F.collect_set(f"_{prefix}_person_id")).alias(
                f"_{prefix}_person_ids"
            )
        )
    return selected.groupBy("_context_key").agg(*aggregates)


def _build_document_context(cfg, rows):
    """Build one fail-closed context bundle per document key without role filtering."""
    spec = _document_context_spec(cfg)
    if spec is None:
        raise ValueError("document_context route missing")
    context_key = spec["context_key"]
    ordinary_routes = [
        route for route in cfg.get("person_routes", []) if route[0] != "document_context"
    ]
    if ordinary_routes:
        base = resolve_persons(rows, ordinary_routes)
        base = base.withColumn(
            "_route_person_ids",
            F.when(
                F.col("person_id").isNotNull(), F.array(F.col("person_id").cast("long"))
            ).otherwise(F.expr("cast(array() as array<bigint>)")),
        )
    else:
        base = (
            rows.withColumn("person_id", F.lit(None).cast("long"))
            .withColumn("resolution_status", F.lit("unresolved"))
            .withColumn("_route_person_ids", F.expr("cast(array() as array<bigint>)"))
        )
    base = base.withColumn("_context_key", F.col(context_key).cast("string"))
    if spec.get("resolved_person_col"):
        base = base.withColumn(
            "_route_person_ids",
            F.array_union(
                F.col("_route_person_ids"),
                F.when(
                    F.col(spec["resolved_person_col"]).isNotNull(),
                    F.array(F.col(spec["resolved_person_col"]).cast("long")),
                ).otherwise(F.expr("cast(array() as array<bigint>)")),
            ),
        )

    if spec.get("record_identifiers"):
        record = _context_source_aggregate(spec["record_identifiers"], "record")
        base = base.join(record, "_context_key", "left")
    else:
        base = (
            base.withColumn("_record_names", _empty_string_array())
            .withColumn("_record_aliases", _empty_string_array())
            .withColumn("_record_dobs", _empty_date_array())
        )

    if spec.get("linked_contacts"):
        contacts = _context_source_aggregate(spec["linked_contacts"], "contact")
        base = base.join(contacts, "_context_key", "left")
    else:
        base = (
            base.withColumn("_contact_names", _empty_string_array())
            .withColumn("_contact_aliases", _empty_string_array())
            .withColumn("_contact_dobs", _empty_date_array())
            .withColumn("_contact_person_ids", F.expr("cast(array() as array<bigint>)"))
        )

    base = base.withColumn(
        "_context_person_ids",
        F.array_distinct(
            F.array_union(
                F.coalesce("_route_person_ids", F.expr("cast(array() as array<bigint>)")),
                F.coalesce("_contact_person_ids", F.expr("cast(array() as array<bigint>)")),
            )
        ),
    )
    context_people = (
        base.select(
            "_context_key",
            F.explode_outer("_context_person_ids").alias("person_id"),
        )
        .where(F.col("person_id").isNotNull())
        .distinct()
    )
    if not SKIP_FINGERPRINT_REFRESH:
        refresh_person_fingerprints(
            context_people.select("person_id"),
            include_source_deltas=True,
        )
    identity = spark.table(f"{CONTROL_SCHEMA}.person_identifier_current").select(
        "person_id", *IDENTITY_VALUE_COLUMNS
    )
    empty_strings = _empty_string_array()
    people = (
        context_people.join(identity, "person_id", "inner")
        .groupBy("_context_key")
        .agg(
            *[
                F.array_distinct(
                    F.flatten(F.collect_list(F.coalesce(F.col(column), empty_strings)))
                ).alias(f"_person_{column}")
                for column in [
                    "first_names", "middle_names", "last_names", "nickname_tokens",
                    "aliases", "relatives", "informants",
                ]
            ],
            F.array_distinct(F.collect_list("dob")).alias("_person_dobs"),
            F.sha2(
                F.to_json(F.array_sort(F.collect_set("identity_fingerprint"))), 256
            ).alias("_context_identity_fingerprint"),
        )
    )
    base = base.join(people, "_context_key", "left")
    names = _union_arrays(
        [F.col("_record_names"), F.col("_contact_names"),
         F.col("_person_first_names"), F.col("_person_last_names")],
        _empty_string_array(),
    )
    aliases = _union_arrays(
        [F.col("_record_aliases"), F.col("_contact_aliases"),
         F.col("_person_aliases"), F.col("_person_relatives"),
         F.col("_person_informants"), names],
        _empty_string_array(),
    )
    dobs = _union_arrays(
        [F.col("_record_dobs"), F.col("_contact_dobs"), F.col("_person_dobs")],
        _empty_date_array(),
    )
    base = (
        base.withColumn("first_names", names)
        .withColumn("middle_names", F.coalesce("_person_middle_names", _empty_string_array()))
        .withColumn("last_names", names)
        .withColumn("nickname_tokens", F.coalesce("_person_nickname_tokens", _empty_string_array()))
        .withColumn("aliases", aliases)
        .withColumn("relatives", F.coalesce("_person_relatives", _empty_string_array()))
        .withColumn("informants", F.coalesce("_person_informants", _empty_string_array()))
        .withColumn(
            "addresses",
            F.lit(None).cast(
                "array<struct<STREET_ADDR:string,STREET_ADDR2:string,STREET_ADDR3:string,"
                "STREET_ADDR4:string,CITY:string,COUNTY:string,STATE:string,"
                "COUNTRY:string,ZIPCODE:string,POSTAL_IDENTIFIER:string>>"
            ),
        )
        .withColumn("dobs", dobs)
        .withColumn("dob", F.expr("try_element_at(dobs, 1)"))
        .withColumn(
            "identity_fingerprint",
            F.col("_context_identity_fingerprint"),
        )
        .withColumn(
            "person_id",
            F.expr("try_element_at(_context_person_ids, 1)").cast("long"),
        )
    )
    has_identifiers = (
        (F.size(names) > 0)
        | (F.size(aliases) > 0)
        | (F.size(dobs) > 0)
        | (F.size(F.col("_context_person_ids")) > 0)
    )
    recogniser_only = (
        not spec.get("record_identifiers")
        and not spec.get("linked_contacts")
        and not spec.get("resolved_person_col")
        and not ordinary_routes
        and bool(spec.get("pattern_recognisers"))
    )
    base = base.withColumn(
        "_context_has_data", has_identifiers | F.lit(recogniser_only)
    ).withColumn(
        "resolution_status",
        F.when(F.col("_context_has_data"), F.lit("resolved")).otherwise(
            F.lit("no_context")
        ),
    )
    derived_fingerprint = F.sha2(
        F.to_json(
            F.struct(
                F.array_sort(names).alias("names"),
                F.array_sort(aliases).alias("aliases"),
                F.array_sort(dobs).alias("dobs"),
                F.array_sort(F.col("_context_person_ids")).alias("person_ids"),
                F.array(*[F.lit(value) for value in spec.get("pattern_recognisers", [])])
                .alias("recognisers"),
            )
        ),
        256,
    )
    current_context = (
        F.col(spec["context_fingerprint_col"]).cast("string")
        if spec.get("context_fingerprint_col")
        else derived_fingerprint
    )
    return base.withColumn("_current_context_fingerprint", current_context)


def _valid_nhs_number(value):
    digits = re.sub(r"\s", "", value or "")
    if len(digits) != 10 or not digits.isdigit():
        return False
    total = sum(int(digit) * weight for digit, weight in zip(digits[:9], range(10, 1, -1)))
    check = 11 - (total % 11)
    check = 0 if check == 11 else check
    return check != 10 and check == int(digits[-1])


def _apply_pattern_recognisers(value, recognisers, dobs):
    if value is None:
        return value, 0
    output = value
    count = 0
    enabled = set(recognisers or [])
    if "nhs_number" in enabled:
        pattern = re.compile(r"\b\d{3}\s?\d{3}\s?\d{4}\b")
        output, matched = pattern.subn(
            lambda match: "[REDACTED NHS NUMBER]"
            if _valid_nhs_number(match.group(0)) else match.group(0),
            output,
        )
        count += matched
    if "uk_postcode" in enabled:
        output, matched = re.subn(
            r"(?i)\b(?:GIR ?0AA|[A-Z]{1,2}\d[A-Z\d]? ?\d[A-Z]{2})\b",
            "[REDACTED POSTCODE]",
            output,
        )
        count += matched
    if "phone" in enabled:
        output, matched = re.subn(
            r"(?<!\d)(?:(?:\+44\s?|\(?0)(?:\d[\s().-]?){8,11}\d)(?!\d)",
            "[REDACTED PHONE]",
            output,
        )
        count += matched
    dob_values = set()
    for value_dob in dobs or []:
        if value_dob is not None:
            dob_values.update({
                value_dob.strftime("%Y-%m-%d"),
                value_dob.strftime("%d/%m/%Y"),
                value_dob.strftime("%d-%m-%Y"),
            })
    date_pattern = re.compile(r"\b(?:\d{4}-\d{2}-\d{2}|\d{1,2}[/-]\d{1,2}[/-]\d{4})\b")
    if "any_dob_shaped_date" in enabled:
        output, matched = date_pattern.subn("[REDACTED DATE]", output)
        count += matched
    elif "dob_in_context" in enabled and dob_values:
        output, matched = date_pattern.subn(
            lambda match: "[REDACTED DOB]" if match.group(0) in dob_values else match.group(0),
            output,
        )
        count += matched
    return output, count


def _redact_document_row(
    texts, text_modes, first_names, middle_names, last_names, nickname_tokens,
    aliases, relatives, informants, addresses, dob, dobs, pattern_recognisers,
):
    try:
        output, total = [], 0
        dates = [value for value in (dobs or []) if value is not None]
        if dob is not None and dob not in dates:
            dates.insert(0, dob)
        dates = dates or [None]
        for value, text_mode in zip(texts or [], text_modes or []):
            # MARKUP_NORMALISE_V1: RTF/HL7/HTML -> plain text before redaction (scalar texts only)
            current = value if text_mode == "json_string_leaves" else _plain_for_redaction(value)
            for current_dob in dates:
                redact_fn = (
                    redact_variant_json
                    if text_mode == "json_string_leaves"
                    else redact_with_count
                )
                current, matched = redact_fn(
                    current,
                    list(first_names or []) + list(nickname_tokens or []),
                    middle_names or [],
                    last_names or [],
                    current_dob,
                    addresses or [],
                    aliases or [],
                    relatives or [],
                    informants or [],
                    DEFAULT_WHITELIST,
                )
                total += matched
            current, matched = _apply_pattern_recognisers(
                current, pattern_recognisers, dates
            )
            total += matched
            output.append(current)
        return output, total, True, None
    except Exception as exc:
        return None, 0, False, f"{type(exc).__name__}: {exc}"[:4000]


redact_document_row_udf = F.udf(_redact_document_row, REDACTION_RESULT_SCHEMA)


def _prepare_document_context(feed, rows):
    cfg = FEED_REGISTRY[feed]
    spec = _document_context_spec(cfg)
    texts = F.array(*[F.col(column).cast("string") for column in cfg["text_cols"]])
    text_modes = F.array(*[
        F.lit(cfg.get("text_modes", {}).get(column, "scalar"))
        for column in cfg["text_cols"]
    ])
    output = rows.withColumn(
        "_redacted",
        redact_document_row_udf(
            texts, text_modes, "first_names", "middle_names", "last_names",
            "nickname_tokens", "aliases", "relatives", "informants", "addresses",
            "dob", "dobs",
            F.array(*[F.lit(value) for value in spec.get("pattern_recognisers", [])]),
        ),
    )
    for index, anon_column in enumerate(cfg["text_cols"].values(), 1):
        output = output.withColumn(
            anon_column,
            F.when(
                F.col("_context_has_data") & F.col("_redacted.success"),
                F.element_at("_redacted.texts", index),
            ),
        )
    return output.select(
        *cfg["key_cols"],
        *cfg["text_cols"].values(),
        F.when(~F.col("_context_has_data"), F.lit("no_context"))
        .when(F.col("_redacted.success"), F.lit("anonymized"))
        .otherwise(F.lit("failed")).alias("anon_status"),
        F.lit(REDACTOR_VERSION).alias("anon_redactor_version"),
        F.col("_current_source_text_sha").alias("anon_source_text_sha"),
        F.col("identity_fingerprint").alias("anon_identity_fingerprint"),
        F.col("_current_context_fingerprint").alias("anon_context_fingerprint"),
        F.when(F.col("_context_has_data"), F.col("_redacted.redaction_count"))
        .otherwise(F.lit(0)).cast("long").alias("anon_redaction_count"),
        F.current_timestamp().alias("anon_processed_at"),
        F.when(
            F.col("_context_has_data") & ~F.col("_redacted.success"),
            F.col("_redacted.error_detail"),
        ).alias("_error_detail"),
    )


def _document_candidate_predicate(cfg):
    spec = _document_context_spec(cfg)
    accepted = list(cfg["accepted_versions"])
    retry_cutoff = F.current_timestamp() - F.expr(
        f"INTERVAL {int(cfg['unresolved_retry_days'])} DAYS"
    )
    predicate = (
        F.col("anon_status").isNull()
        | F.col("anon_processed_at").isNull()
        | ~F.col("anon_source_text_sha").eqNullSafe(_text_hash(cfg))
        | F.col("anon_redactor_version").isNull()
        | ~F.col("anon_redactor_version").isin(*accepted)
        | _relative_stopword_requeue(cfg)  # RELATIVE_STOPWORDS_V1 (2026-11-30)
        | _markup_requeue(cfg)  # MARKUP_NORMALISE_V1 (2026-12-01)
        | ((F.col("anon_status") == "anonymized") & _anon_output_missing_for_present_source(cfg))
        | (
            F.col("anon_status").isin("unresolved_person", "no_context", "failed")
            & (F.col("anon_processed_at") < retry_cutoff)
        )
        | (F.col(cfg["priority_col"]).cast("timestamp") > F.col("anon_processed_at"))
    )
    if spec.get("context_fingerprint_col"):
        predicate = predicate | ~F.col("anon_context_fingerprint").eqNullSafe(
            F.col(spec["context_fingerprint_col"]).cast("string")
        )
    return predicate


def _run_document_context_feed(feed):
    """Bounded document-context path; one deterministic batch per invocation."""
    cfg = FEED_REGISTRY[feed]
    started = datetime.now(timezone.utc)
    source = spark.table(cfg["table"]).where(F.expr(cfg["eligibility"]))
    candidates = source.where(_document_candidate_predicate(cfg))
    eligible_total = int(candidates.count())
    if eligible_total == 0:
        return {
            "status": "success", "stop_reason": None, "processed": 0, "touched": 0,
            "batches": 0, "total_groups": 0, "eligible_total": 0,
            "remaining_estimate": 0, "elapsed_seconds": _elapsed_seconds(),
        }
    batch_cap = min(
        int(WORK_CAP_ROWS) if WORK_CAP_ROWS else int(cfg.get("batch_resolved_rows", 100000)),
        int(cfg.get("batch_unresolved_rows", 100000)),
    )
    batch = candidates.orderBy(
        F.col(cfg["priority_col"]).desc_nulls_last(),
        *[F.col(column).asc_nulls_last() for column in cfg["key_cols"]],
    ).limit(batch_cap)
    context = _build_document_context(cfg, batch).withColumn(
        "_current_source_text_sha", _text_hash(cfg)
    )
    output = _prepare_document_context(feed, context)
    processed = merge_batch(feed, output, "document_context", None, started)
    remaining = max(eligible_total - processed, 0)
    return {
        "status": "partial" if remaining else "success",
        "stop_reason": "work_cap" if remaining else None,
        "processed": processed, "touched": 0, "batches": 1, "total_groups": 1,
        "eligible_total": eligible_total, "remaining_estimate": remaining,
        "elapsed_seconds": _elapsed_seconds(),
    }


def ensure_feed_output_columns(cfg):
    """Re-establish governed output columns after a producer replaces its table."""
    table = cfg["table"]
    quoted = ".".join("`" + part.replace("`", "``") + "`" for part in table.split("."))
    expected = {name: "string" for name in cfg["text_cols"].values()}
    expected.update({
        "anon_status": "string", "anon_redactor_version": "string",
        "anon_source_text_sha": "string", "anon_identity_fingerprint": "string",
        "anon_context_fingerprint": "string",
        "anon_redaction_count": "bigint", "anon_processed_at": "timestamp",
    })
    existing = {field.name: field.dataType.simpleString() for field in spark.table(table).schema}
    wrong = {name: existing[name] for name, kind in expected.items()
             if name in existing and existing[name] != kind}
    if wrong:
        raise RuntimeError(f"{table}: incompatible anonymous-output types: {wrong}")
    missing = {name: kind for name, kind in expected.items() if name not in existing}
    if missing:
        columns = ", ".join(f"`{name}` {kind}" for name, kind in missing.items())
        spark.sql(f"ALTER TABLE {quoted} ADD COLUMNS ({columns})")
    # Replay tags on existing columns too, to recover a failed partial DDL attempt.
    for name in expected:
        risk, severity = ("3", "2") if name in cfg["text_cols"].values() else ("1", "1")
        spark.sql(f"ALTER TABLE {quoted} ALTER COLUMN `{name}` SET TAGS "
                  f"('ig_risk'='{risk}', 'ig_severity'='{severity}')")


def _persist_candidates(candidates, stage):
    """ANON_PLAN_ONCE_V1 (2026-12-06): evaluate the candidate set once; return the stage table it was written to.

    The candidate set (drift union cheap, one row per key) was a lazy DataFrame read twice, for the metrics and for
    the capped slice; each read re-ran the full source scan, the cheap predicate (with the markup sniff) and the
    drift join. Only the narrow columns are kept (keys, _priority, _drift, _cheap). The caller drops the stage.
    """
    candidates.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(stage)
    return spark.table(stage)


def run_feed(feed):
    ensure_control_tables(spark)
    _assert_feed_grain_approved(feed)
    cfg = FEED_REGISTRY[feed]
    ensure_feed_output_columns(cfg)
    if _document_context_spec(cfg) is not None:
        return _run_document_context_feed(feed)
    text_columns = list(cfg["text_cols"])
    planned = datetime.now(timezone.utc)
    source = spark.table(cfg["table"]).where(F.expr(cfg["eligibility"]))
    work_stage = f"{CONTROL_SCHEMA}._work_{_safe_name(feed)}_{_safe_name(RUN_ID)}"
    candidate_stage = f"{CONTROL_SCHEMA}._cand_{_safe_name(feed)}_{_safe_name(RUN_ID)}"  # ANON_PLAN_ONCE_V1

    key_priority = [
        *cfg["key_cols"],
        F.col(cfg["priority_col"]).cast("timestamp").alias("_priority"),
    ]
    cheap = (
        source.where(_cheap_candidate_predicate(cfg))
        .select(*key_priority)
        .withColumn("_drift", F.lit(False))
        .withColumn("_cheap", F.lit(True))
    )
    drift = (
        _drift_rows(feed, cfg, source)
        .select(*key_priority)
        .withColumn("_drift", F.lit(True))
        .withColumn("_cheap", F.lit(False))
    )
    # A key can arrive by both routes; keep one row that remembers both (touch_rows only touches _cheap rows).
    candidates = (
        drift.unionByName(cheap)
        .groupBy(*cfg["key_cols"])
        .agg(
            F.max("_priority").alias("_priority"),
            F.max("_drift").alias("_drift"),
            F.max("_cheap").alias("_cheap"),
        )
    )
    try:
        candidates = _persist_candidates(candidates, candidate_stage)  # ANON_PLAN_ONCE_V1: one pass, read back
        candidate_metrics = candidates.agg(
            F.count("*").alias("eligible_total"),
            F.sum(F.col("_drift").cast("long")).alias("drift_total"),
        ).first()
        eligible_total = int(candidate_metrics.eligible_total or 0)
        drift_total = int(candidate_metrics.drift_total or 0)
        if eligible_total == 0:
            finished = datetime.now(timezone.utc)
            spark.createDataFrame(
                [(feed, "plan", json.dumps({
                    "eligible_total": 0, "drift_total": 0, "work_rows": 0,
                    "touched": 0, "work_cap_rows": WORK_CAP_ROWS,
                    "work_bucket_count": 0,
                }), 0, RUN_ID, planned, finished, None, "success", None)],
                "feed string, lane string, cursor string, batch_rows long, run_id string, "
                "started_at timestamp, finished_at timestamp, last_refresh_ts timestamp, "
                "status string, detail string",
            ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
            _record_drift_watermark(feed, finished)
            return {
                "status": "success", "stop_reason": None,
                "processed": 0, "touched": 0, "batches": 0, "total_groups": 0,
                "eligible_total": 0, "drift_total": 0, "work_rows": 0,
                "remaining_estimate": 0, "elapsed_seconds": _elapsed_seconds(),
            }
        slice_df = candidates
        if WORK_CAP_ROWS and eligible_total > WORK_CAP_ROWS:
            slice_df = (
                candidates
                .orderBy(F.col("_drift").desc(), F.col("_priority").desc_nulls_last(), *[F.col(c) for c in cfg["key_cols"]])
                .limit(WORK_CAP_ROWS)
            )
        slice_target_rows = (
            min(eligible_total, WORK_CAP_ROWS) if WORK_CAP_ROWS else eligible_total
        )
        work_bucket_count = _adaptive_work_bucket_count(slice_target_rows)
        if _deadline_reached():
            return {
                "status": "partial", "stop_reason": "deadline",
                "processed": 0, "batches": 0,
                "eligible_total": eligible_total, "drift_total": drift_total,
                "elapsed_seconds": _elapsed_seconds(),
            }

        slice_rows = (
            slice_df.select(*cfg["key_cols"], "_drift", "_cheap")
            .join(source, cfg["key_cols"], "inner")
        )
        resolved = resolve_persons(slice_rows, cfg["person_routes"])
        refresh_person_fingerprints(
            resolved.select("person_id").where(F.col("person_id").isNotNull()),
            include_source_deltas=not SKIP_FINGERPRINT_REFRESH,
        )
        fingerprints = spark.table(
            f"{CONTROL_SCHEMA}.person_identifier_current"
        ).select(
            F.col("person_id").alias("_fingerprint_person_id"),
            F.col("identity_fingerprint").alias("_current_identity_fingerprint"),
        )
        inspected = (
            resolved.join(
                fingerprints,
                F.col("person_id") == F.col("_fingerprint_person_id"),
                "left",
            )
            .withColumn("_current_source_text_sha", _text_hash(cfg))
            .withColumn("_row_key", _row_key_json(cfg))
            .join(_acked_fingerprints(feed), "_row_key", "left")
        )
        accepted = list(cfg["accepted_versions"])
        retry_cutoff = F.current_timestamp() - F.expr(
            f"INTERVAL {int(cfg['unresolved_retry_days'])} DAYS"
        )
        anon_output_null = _anon_output_missing_for_present_source(cfg)
        needs_work = (
            F.col("anon_status").isNull()
            | ~F.col("anon_source_text_sha").eqNullSafe(
                F.col("_current_source_text_sha")
            )
            | F.col("anon_redactor_version").isNull()
            | ~F.col("anon_redactor_version").isin(*accepted)
            | _relative_stopword_requeue(cfg)  # RELATIVE_STOPWORDS_V1 (2026-11-30)
            | _markup_requeue(cfg)  # MARKUP_NORMALISE_V1 (2026-12-01)
            | (
                (F.col("anon_status") == "anonymized")
                & ~F.col("anon_identity_fingerprint").eqNullSafe(
                    F.col("_current_identity_fingerprint")
                )
                & ~(
                    # Acknowledged only for this exact row state and this exact fingerprint.
                    F.coalesce(F.col("_acked_state_hash") == _published_state_hash(cfg), F.lit(False))
                    & F.col("_acked_identity_fingerprint").eqNullSafe(F.col("_current_identity_fingerprint"))
                )
            )
            | ((F.col("anon_status") == "anonymized") & anon_output_null)
            | (
                (F.col("anon_status") == "unresolved_person")
                & F.col("anon_processed_at").isNotNull()
                & (F.col("anon_processed_at") < retry_cutoff)
            )
        )
        inspected_stage = (
            inspected
            .withColumn("_needs_work", needs_work)
            .withColumn(
                "_anon_lane",
                F.when(
                    F.col("resolution_status") == "resolved", F.lit("resolved")
                ).otherwise(F.lit("unresolved")),
            )
            .withColumn("_row_key", _row_key_json(cfg))
            .withColumn(
                "_anon_bucket",
                F.when(
                    F.col("resolution_status") == "resolved",
                    F.pmod(F.xxhash64("person_id"), F.lit(WORK_BUCKET_COUNT)),
                ).otherwise(
                    F.pmod(F.xxhash64("_row_key"), F.lit(WORK_BUCKET_COUNT))
                ).cast("int"),
            )
            .withColumn(
                "_anon_work_bucket",
                F.when(
                    F.col("resolution_status") == "resolved",
                    F.pmod(
                        F.xxhash64("person_id"), F.lit(work_bucket_count)
                    ),
                ).otherwise(
                    F.pmod(
                        F.xxhash64("_row_key"), F.lit(work_bucket_count)
                    )
                ).cast("int"),
            )
            .select(
                *cfg["key_cols"],
                *text_columns,
                "person_id",
                "resolution_status",
                "_current_source_text_sha",
                "_row_key",
                "_anon_bucket",
                "_anon_work_bucket",
                "_anon_lane",
                "_needs_work",
                "_cheap",
            )
        )
        (
            inspected_stage.write.mode("overwrite")
            .partitionBy("_anon_work_bucket")
            .saveAsTable(work_stage)
        )
        inspected_rows = spark.table(work_stage)
        worklist = inspected_rows.where(F.col("_needs_work"))
        resolved_groups = _bucket_groups(
            worklist,
            lane="resolved",
            target_items=int(cfg["batch_persons"]),
            target_rows=int(cfg.get("batch_resolved_rows", 100000)),
            target_text_chars=cfg.get("batch_text_chars"),
            text_columns=text_columns,
        )
        unresolved_groups = _bucket_groups(
            worklist,
            lane="unresolved",
            target_items=int(cfg["batch_unresolved_rows"]),
            target_rows=int(cfg["batch_unresolved_rows"]),
            target_text_chars=cfg.get("batch_text_chars"),
            text_columns=text_columns,
        )
        work_rows = sum(
            group["rows"] for group in resolved_groups + unresolved_groups
        )
        touched = touch_rows(feed, inspected_rows.where(~F.col("_needs_work") & F.col("_cheap")))
        # Drift-only rows that needed no work keep their state. Since ANON_DRIFT_SETTLE_V1 _drift_rows leaves settled
        # rows out, so this count is near 0 (a row settled between planning and inspection).
        drift_settled = int(inspected_rows.where(~F.col("_needs_work") & ~F.col("_cheap")).count())
        spark.createDataFrame(
            [(feed, "plan", json.dumps({
                "eligible_total": eligible_total,
                "drift_total": drift_total,
                "work_rows": work_rows,
                "touched": touched,
                "drift_settled": drift_settled,
                "work_cap_rows": WORK_CAP_ROWS,
                "work_bucket_count": work_bucket_count,
                "batch_resolved_rows": int(cfg.get("batch_resolved_rows", 100000)),
                "batch_unresolved_rows": int(cfg["batch_unresolved_rows"]),
                "batch_text_chars": cfg.get("batch_text_chars"),
            }), work_rows, RUN_ID, planned, datetime.now(timezone.utc), None, "success", None)],
            "feed string, lane string, cursor string, batch_rows long, run_id string, "
            "started_at timestamp, finished_at timestamp, last_refresh_ts timestamp, "
            "status string, detail string",
        ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
        processed = 0
        batches = 0
        stop_reason = None
        for lane, groups in [
            ("resolved", resolved_groups),
            ("unresolved", unresolved_groups),
        ]:
            for group in groups:
                if batches >= MAX_BATCHES:
                    stop_reason = "max_batches"
                    break
                if _deadline_reached():
                    stop_reason = "deadline"
                    break
                bucket_ids = group["bucket_ids"]
                batch = worklist.where(
                    (F.col("_anon_lane") == lane)
                    & F.col("_anon_work_bucket").isin(bucket_ids)
                )
                started = datetime.now(timezone.utc)
                output = (
                    _prepare_resolved(feed, batch)
                    if lane == "resolved"
                    else _prepare_unresolved(feed, batch)
                )
                processed += merge_batch(
                    feed, output, lane, _bucket_cursor(bucket_ids), started
                )
                batches += 1
            if stop_reason:
                break
        total_groups = len(resolved_groups) + len(unresolved_groups)
        slice_complete = batches == total_groups
        capped = bool(WORK_CAP_ROWS) and eligible_total > WORK_CAP_ROWS
        drift_through = datetime.now(timezone.utc)
        if slice_complete and not capped:
            _record_drift_watermark(feed, drift_through)
        elif slice_complete and capped and drift_total <= WORK_CAP_ROWS:
            _record_drift_watermark(feed, drift_through)
        has_more = (not slice_complete) or capped
        if not stop_reason and capped:
            stop_reason = "work_cap"
        return {
            "status": "partial" if has_more else "success",
            "stop_reason": stop_reason,
            "processed": processed,
            "touched": touched,
            "batches": batches,
            "total_groups": total_groups,
            "eligible_total": eligible_total,
            "drift_total": drift_total,
            "work_rows": work_rows,
            "drift_settled": drift_settled,
            "remaining_estimate": max(eligible_total - processed - touched - drift_settled, 0),
            "elapsed_seconds": _elapsed_seconds(),
        }
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {work_stage}")
        spark.sql(f"DROP TABLE IF EXISTS {candidate_stage}")  # ANON_PLAN_ONCE_V1

ensure_control_tables(spark)
try:
    if ACTION == "init_controls":
        tag_control_tables(spark)
        result = {"status": "success", "elapsed_seconds": _elapsed_seconds()}
    elif ACTION == "refresh_fingerprints":
        refresh_person_fingerprints()
        result = {"status": "success", "elapsed_seconds": _elapsed_seconds()}
    elif ACTION == "eligible_count":
        count = eligible_rows(FEED).count()
        spark.createDataFrame(
            [(FEED, "eligible_count", None, count, RUN_ID, datetime.now(timezone.utc),
              datetime.now(timezone.utc), None, "success", None)],
            "feed string, lane string, cursor string, batch_rows long, run_id string, started_at timestamp, "
            "finished_at timestamp, last_refresh_ts timestamp, status string, detail string",
        ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_progress")
        result = {
            "status": "success", "eligible_count": int(count),
            "elapsed_seconds": _elapsed_seconds(),
        }
    elif ACTION == "initialize_legacy_blob_state":
        result = initialize_legacy_blob_state()
    elif ACTION == "run":
        result = run_feed(FEED)
    else:
        raise ValueError(f"unknown action: {ACTION}")
except Exception as exc:
    detail = f"{type(exc).__name__}: {exc}"[:4000]
    spark.createDataFrame(
        [(FEED, RUN_ID, "__run__", detail, datetime.now(timezone.utc))],
        "feed string, run_id string, row_key string, error_detail string, recorded_at timestamp",
    ).write.mode("append").saveAsTable(f"{CONTROL_SCHEMA}.engine_errors")
    raise

payload = {"action": ACTION, "feed": FEED, "run_id": RUN_ID, **result}
print(json.dumps(payload, default=str, sort_keys=True))
dbutils.notebook.exit(json.dumps(payload, default=str, sort_keys=True))
