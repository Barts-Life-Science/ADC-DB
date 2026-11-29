# Databricks notebook source
# MAGIC %md
# MAGIC # cancer_iqemo_notes_forms (IQEMO_NOTES_FORMS_V1)
# MAGIC
# MAGIC iQemo patient notes and iQemo forms and checklists, from the tables landed on 2026-11-26 (batch
# MAGIC `iqemo_expansion_v1_20261126`) and the answer decode landed on 2026-11-27 (`iqemo_item_option_v1_20261127`).
# MAGIC Phase 3 of the iQemo integration: notes become a lane of silver `text_document`; forms become an arm of silver
# MAGIC `clinical_form` and `clinical_form_response` beside PowerForms.
# MAGIC
# MAGIC **Runs only inside `cancer_pipeline`**, through `%run ./cancer_iqemo_notes_forms`, after
# MAGIC `%run ./cancer_iqemo_clinical` (it reuses `iq`, `with_patient_link`, `blank_to_null`, `IDENTITY_COLUMNS`, and
# MAGIC `cancer_pipeline`'s `publish`, `_f`, `RAW`, `TARGET_SCHEMA` and `results`).
# MAGIC
# MAGIC | Table | Grain | Rows at build |
# MAGIC |---|---|---|
# MAGIC | `map_iqemo_patient_note` | one iQemo `PatientNoteID`: a nursing, pharmacy, scheduling or imported note, or a reply to one | about 278k |
# MAGIC | `map_iqemo_form` | one `PatientAssessmentID` of an ungraded assessment type (referral forms, checklists, prescription authorisation forms) | about 14.2k |
# MAGIC | `map_iqemo_form_response` | one `PatientAssessmentItemScoreID` of those forms: one question and its answer | about 525k |
# MAGIC
# MAGIC Graded assessment types (those with a `GradeLabel`: toxicity criteria) are not forms here; phase 2 publishes
# MAGIC them as `map_iqemo_toxicity_grade`. Bronze rules kept: every source row is published (iQemo deletes with
# MAGIC `ACTIVE_IND` = 0); identifiers and free text are kept and tagged; lookups are joined beside the id. iQemo stores
# MAGIC UK wall-clock times; they are published as recorded. The anonymisation engine adds `anon_*` columns to the note
# MAGIC table (feed `iqemo_patient_note`); `publish` assigns only this builder's columns, so a re-publish keeps them.

# COMMAND ----------

import re

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, DoubleType, BooleanType, TimestampType

for _name in ("publish", "_f", "iq", "with_patient_link", "results", "_assert_columns", "blank_to_null", "IDENTITY_COLUMNS"):
    assert _name in globals(), (f"cancer_iqemo_notes_forms runs only via %run from cancer_pipeline after "
                                f"cancer_iqemo_clinical; {_name} is missing")

T_IQEMO_NOTE = f"{TARGET_SCHEMA}.map_iqemo_patient_note"
T_IQEMO_FORM = f"{TARGET_SCHEMA}.map_iqemo_form"
T_IQEMO_FORM_RESPONSE = f"{TARGET_SCHEMA}.map_iqemo_form_response"
# IQEMO_SNOMED_MAP_V1: the SNOMED concept each form question records (Opus-verified mapping, provenance on the row).
QUESTION_MAP = "3_lookup.omop.iqemo_form_question_map"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight
# MAGIC
# MAGIC Every source must exist with the columns used below, and every id used as "one row per id" must be unique.
# MAGIC A broken assumption stops the run; nothing is deduplicated.

# COMMAND ----------

NOTES_FORMS_COLUMNS = {
    "patient_note": ["PatientNoteID", "PatientID", "PatientNoteCategoryID", "NoteType", "NoteSubject", "Note",
                     "ReplyToPatientNoteID", "TreatmentCycleNoteID", "PrescriptionID", "UserID", "RequiresAction",
                     "IsHighPriority", "ActionDueDate", "ActionCompletedDate", "ActionCompletedByUserID", "TaskDueDate",
                     "SentTo", "SMS", "Email", "NotifyTagged", "IsShownOnCycles", "IsShownOnPrintedPrescriptions",
                     "IsOnReadyToConfirmList", "DateReadByNoteAuthor", "PatientNoteMessageID", "UserMessageID",
                     "DeletedByUserID", "DateDeleted", "DateCreated", "DateUpdated"],
    "patient_note_category": ["PatientNoteCategoryID", "Description"],
    "patient_assessment": ["PatientAssessmentID", "PatientID", "AssessmentTypeID", "PatientAssessmentDate",
                           "PatientReported", "FinalScore", "FinalScoreText", "VersionNumber", "ExternalID", "UserID",
                           "UpdatedByUserID", "DateCreated", "DateUpdated", "DateDeleted"],
    "patient_assessment_item_score": ["PatientAssessmentItemScoreID", "PatientAssessmentID", "AssessmentItemID",
                                      "DataValue", "Grade", "Notes", "ChemotherapyCourseID", "TreatmentCycleID",
                                      "CycleDay", "EpisodeID", "PatientContactID", "CycleActionCriteriaID",
                                      "RecordedByUserID", "Deleted", "DateCreated", "DateUpdated"],
    "assessment_type": ["AssessmentTypeID", "Name", "GradeLabel", "RazorCode"],
    "assessment_item": ["AssessmentItemID", "Name", "Label", "Code", "Category", "DataType", "Type", "TermDefinition"],
    "patient_assessment_item_option": ["AssessmentItemID", "AssessmentItemGrade", "Description", "Severity", "Score",
                                       "DisplayComment"],
}

NOTES_FORMS_UNIQUE_KEYS = {
    "patient_note": ["PatientNoteID"], "patient_note_category": ["PatientNoteCategoryID"],
    "patient_assessment": ["PatientAssessmentID"], "patient_assessment_item_score": ["PatientAssessmentItemScoreID"],
    "assessment_type": ["AssessmentTypeID"], "assessment_item": ["AssessmentItemID"],
    "patient_assessment_item_option": ["AssessmentItemID", "AssessmentItemGrade"],
}

_missing = [iq(n) for n in NOTES_FORMS_COLUMNS if not bronze_table_exists(iq(n))] + \
    ([QUESTION_MAP] if not bronze_table_exists(QUESTION_MAP) else [])
assert not _missing, (f"IQEMO_NOTES_FORMS_V1: missing sources {_missing} (the item option table is landed by "
                      f"CC/IqemoIntegration_20261126/03_land_item_option)")
for _name, _cols in NOTES_FORMS_COLUMNS.items():
    _assert_columns(iq(_name), _cols + ["ADC_UPDT"])


def _notes_forms_duplicate_grains():
    """Names of the sources whose declared key is not unique, from one UNION ALL query (not one per table)."""
    checks = [
        f"SELECT '{name}' AS src FROM (SELECT 1 FROM {iq(name)} GROUP BY {', '.join(keys)} HAVING count(*) > 1 LIMIT 1)"
        for name, keys in NOTES_FORMS_UNIQUE_KEYS.items()
    ]
    return [r["src"] for r in spark.sql(" UNION ALL ".join(checks)).collect()]


_dups = _notes_forms_duplicate_grains()
assert not _dups, f"IQEMO_NOTES_FORMS_V1: source grain violated in {_dups}; STOP, do not dedupe"
print("[PREFLIGHT] IQEMO_NOTES_FORMS_V1 sources present, column contracts and grains hold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_patient_note
# MAGIC
# MAGIC One row per iQemo patient note, with its category decoded. Replies (`ReplyToPatientNoteID` set) carry no
# MAGIC category of their own; `NOTE_CATEGORY_DESC` is then the category of the note replied to, and
# MAGIC `NOTE_CATEGORY_SOURCE` says so. `NOTE_TEXT` is the note as written (the anonymisation engine reads it).

# COMMAND ----------

NOTE_COMMENT = (
    "iQemo patient notes: one row per PatientNoteID (nursing, pharmacy, scheduling, imported and other notes, and "
    "replies to them), with category, subject, text, author, action and messaging flags, and the person link. Lane "
    "of silver text_document; anonymisation feed iqemo_patient_note (anon_* columns are written by the engine). "
    "Every source row kept (ACTIVE_IND 0 = deleted in iQemo); soft deletes via SOURCE_PRESENT_IND. IQEMO_NOTES_FORMS_V1."
)

SCHEMA_NOTE = StructType([
    _f("PATIENT_NOTE_KEY", StringType(), "sha2 over PATIENT_NOTE_ID. MERGE key."),
    _f("PATIENT_NOTE_ID", IntegerType(), "iQemo PatientNoteID: native id of the note."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("NOTE_CATEGORY_ID", IntegerType(), "iQemo PatientNoteCategoryID of the note (NULL on replies)."),
    _f("NOTE_CATEGORY_DESC", StringType(), "PatientNoteCategory.Description, e.g. Nursing Note; for a reply, the category of the note replied to."),
    _f("NOTE_CATEGORY_SOURCE", StringType(), "note (the note's own category) / reply_parent (taken from the note replied to) / none."),
    _f("NOTE_TYPE", IntegerType(), "iQemo NoteType (1 or 2; meaning not documented in the source)."),
    _f("NOTE_SUBJECT", StringType(), "Note subject line as written (blank -> NULL)."),
    _f("NOTE_TEXT", StringType(), "Note text as written. Free text: may name people."),
    _f("REPLY_TO_PATIENT_NOTE_ID", IntegerType(), "PatientNoteID this note replies to, when it is a reply."),
    _f("TREATMENT_CYCLE_NOTE_ID", IntegerType(), "iQemo treatment cycle note link, when set."),
    _f("PRESCRIPTION_ID", IntegerType(), "iQemo prescription link, when set."),
    _f("AUTHOR_USER_ID", IntegerType(), "iQemo UserID of the author (user table not landed)."),
    _f("REQUIRES_ACTION", BooleanType(), "The note asks for an action."),
    _f("IS_HIGH_PRIORITY", BooleanType(), "Flagged high priority."),
    _f("ACTION_DUE_DATE", TimestampType(), "When the action is due."),
    _f("ACTION_COMPLETED_DATE", TimestampType(), "When the action was completed."),
    _f("ACTION_COMPLETED_BY_USER_ID", IntegerType(), "iQemo user who completed the action."),
    _f("TASK_DUE_DATE", TimestampType(), "Task due date."),
    _f("SENT_TO", StringType(), "Recipients the note was sent to, as recorded. May name people."),
    _f("SMS", BooleanType(), "Sent by SMS."),
    _f("EMAIL", BooleanType(), "Sent by email."),
    _f("NOTIFY_TAGGED", BooleanType(), "Tagged users were notified."),
    _f("IS_SHOWN_ON_CYCLES", IntegerType(), "Shown on treatment cycles (iQemo flag)."),
    _f("IS_SHOWN_ON_PRINTED_PRESCRIPTIONS", IntegerType(), "Shown on printed prescriptions (iQemo flag)."),
    _f("IS_ON_READY_TO_CONFIRM_LIST", BooleanType(), "On the ready-to-confirm list (iQemo flag)."),
    _f("DATE_READ_BY_NOTE_AUTHOR", TimestampType(), "When the author read the replies."),
    _f("PATIENT_NOTE_MESSAGE_ID", StringType(), "iQemo message id of the note."),
    _f("USER_MESSAGE_ID", StringType(), "iQemo user message id."),
    _f("DELETED_BY_USER_ID", IntegerType(), "iQemo user who deleted the note."),
    _f("DATE_DELETED", TimestampType(), "When the note was deleted in iQemo."),
    _f("DELETED", BooleanType(), "The note has a DateDeleted in iQemo."),
    _f("ACTIVE_IND", IntegerType(), "0 when DELETED, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "PatientNote.DateCreated: when the note was written."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "PatientNote.DateUpdated."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def build_patient_note():
    """One row per iQemo PatientNoteID with its category (a reply takes its parent's) and person."""
    n = spark.table(iq("patient_note")).alias("n")
    categories = spark.table(iq("patient_note_category")).select(
        F.col("PatientNoteCategoryID").cast("int").alias("_CAT_ID"), F.trim(F.col("Description")).alias("_CAT_DESC"))
    # The category of the note a reply answers (replies have none of their own; every parent exists in the source).
    parents = (spark.table(iq("patient_note")).select(F.col("PatientNoteID").cast("int").alias("_PARENT_ID"),
                                                      F.col("PatientNoteCategoryID").cast("int").alias("_PARENT_CAT_ID"))
               .join(categories.select(F.col("_CAT_ID").alias("_PARENT_CAT_ID"),
                                       F.col("_CAT_DESC").alias("_PARENT_CAT_DESC")), "_PARENT_CAT_ID", "left"))
    df = (n.join(categories, F.col("n.PatientNoteCategoryID").cast("int") == F.col("_CAT_ID"), "left")
          .join(parents, F.col("n.ReplyToPatientNoteID").cast("int") == F.col("_PARENT_ID"), "left"))
    df = df.withColumn("IQEMO_PATIENT_ID", F.col("n.PatientID").cast("int"))
    df = with_patient_link(df, "IQEMO_PATIENT_ID")
    deleted = F.col("n.DateDeleted").isNotNull()
    return df.select(
        F.col("n.PatientNoteID").cast("int").alias("PATIENT_NOTE_ID"),
        *IDENTITY_COLUMNS,
        F.col("n.PatientNoteCategoryID").cast("int").alias("NOTE_CATEGORY_ID"),
        F.coalesce(F.col("_CAT_DESC"), F.col("_PARENT_CAT_DESC")).alias("NOTE_CATEGORY_DESC"),
        F.when(F.col("_CAT_DESC").isNotNull(), F.lit("note"))
        .when(F.col("_PARENT_CAT_DESC").isNotNull(), F.lit("reply_parent")).otherwise(F.lit("none"))
        .alias("NOTE_CATEGORY_SOURCE"),
        F.col("n.NoteType").cast("int").alias("NOTE_TYPE"),
        blank_to_null(F.col("n.NoteSubject")).alias("NOTE_SUBJECT"),
        F.col("n.Note").alias("NOTE_TEXT"),
        F.col("n.ReplyToPatientNoteID").cast("int").alias("REPLY_TO_PATIENT_NOTE_ID"),
        F.col("n.TreatmentCycleNoteID").cast("int").alias("TREATMENT_CYCLE_NOTE_ID"),
        F.col("n.PrescriptionID").cast("int").alias("PRESCRIPTION_ID"),
        F.col("n.UserID").cast("int").alias("AUTHOR_USER_ID"),
        F.col("n.RequiresAction").cast("boolean").alias("REQUIRES_ACTION"),
        F.col("n.IsHighPriority").cast("boolean").alias("IS_HIGH_PRIORITY"),
        F.col("n.ActionDueDate").cast("timestamp").alias("ACTION_DUE_DATE"),
        F.col("n.ActionCompletedDate").cast("timestamp").alias("ACTION_COMPLETED_DATE"),
        F.col("n.ActionCompletedByUserID").cast("int").alias("ACTION_COMPLETED_BY_USER_ID"),
        F.col("n.TaskDueDate").cast("timestamp").alias("TASK_DUE_DATE"),
        blank_to_null(F.col("n.SentTo")).alias("SENT_TO"),
        F.col("n.SMS").cast("boolean").alias("SMS"), F.col("n.Email").cast("boolean").alias("EMAIL"),
        F.col("n.NotifyTagged").cast("boolean").alias("NOTIFY_TAGGED"),
        F.col("n.IsShownOnCycles").cast("int").alias("IS_SHOWN_ON_CYCLES"),
        F.col("n.IsShownOnPrintedPrescriptions").cast("int").alias("IS_SHOWN_ON_PRINTED_PRESCRIPTIONS"),
        F.col("n.IsOnReadyToConfirmList").cast("boolean").alias("IS_ON_READY_TO_CONFIRM_LIST"),
        F.col("n.DateReadByNoteAuthor").cast("timestamp").alias("DATE_READ_BY_NOTE_AUTHOR"),
        F.col("n.PatientNoteMessageID").cast("string").alias("PATIENT_NOTE_MESSAGE_ID"),
        F.col("n.UserMessageID").cast("string").alias("USER_MESSAGE_ID"),
        F.col("n.DeletedByUserID").cast("int").alias("DELETED_BY_USER_ID"),
        F.col("n.DateDeleted").cast("timestamp").alias("DATE_DELETED"),
        deleted.alias("DELETED"), F.when(deleted, F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        F.col("n.DateCreated").cast("timestamp").alias("SOURCE_DATE_CREATED"),
        F.col("n.DateUpdated").cast("timestamp").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Form layout from the form templates
# MAGIC
# MAGIC iQemo draws each form from a Razor template (`AssessmentType.RazorCode`) that places items with
# MAGIC `@Html.EditorForDynamicItemKey(<AssessmentItemID>)` under `<h2>`/`<h3>` headings. Many items have no label in the
# MAGIC database (the 7A referral forms' items are codes such as `STC-GI1`), so the heading an item sits under and its
# MAGIC position are the best context there is. This reads the 68 templates on the driver (a few hundred KB) and
# MAGIC gives one row per (form type, item) with `SECTION` (nearest heading above it, tags stripped) and `ITEM_ORDER`
# MAGIC (first appearance, 1-based). Items a template does not place get NULL for both.

# COMMAND ----------

_HEADING_OR_ITEM = re.compile(r"<h[1-4][^>]*>([\s\S]*?)</h[1-4]>|DynamicItemKey\(\s*(\d+)")
_TAG = re.compile(r"<[^>]+>")


def form_layout_rows(razor_rows):
    """[(assessment_type_id, assessment_item_id, section, item_order)] from (type id, RazorCode) pairs."""
    out = []
    for type_id, razor in razor_rows:
        section, seen = None, set()
        for match in _HEADING_OR_ITEM.finditer(razor or ""):
            heading, item = match.group(1), match.group(2)
            if heading is not None:
                section = re.sub(r"\s+", " ", _TAG.sub(" ", heading)).strip() or section
            elif int(item) not in seen:
                seen.add(int(item))
                out.append((int(type_id), int(item), section, len(seen)))
    return out


LAYOUT_SCHEMA = StructType([StructField("_LAYOUT_TYPE_ID", IntegerType()), StructField("_LAYOUT_ITEM_ID", IntegerType()),
                            StructField("SECTION", StringType()), StructField("ITEM_ORDER", IntegerType())])


def form_layout():
    """Section heading and display order of every item placed by an ungraded form template."""
    razor = [(r["AssessmentTypeID"], r["RazorCode"]) for r in spark.table(iq("assessment_type"))
             .where(F.coalesce(F.trim(F.col("GradeLabel")), F.lit("")) == "").select("AssessmentTypeID", "RazorCode").collect()]
    return spark.createDataFrame(form_layout_rows(razor), LAYOUT_SCHEMA)

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_form
# MAGIC
# MAGIC One row per completed form or checklist: an assessment whose type has no `GradeLabel`.

# COMMAND ----------

FORM_COMMENT = (
    "iQemo forms and checklists: one row per PatientAssessmentID of an ungraded assessment type (7A referral forms, "
    "pre-chemotherapy and pre-SACT checklists, intrathecal reconciliation, prescription authorisation forms, ...), "
    "with form type, date, author and the person link. Arm of silver clinical_form beside PowerForms; its answers are "
    "map_iqemo_form_response. Graded types (toxicity criteria) are map_iqemo_toxicity_grade. Every source row kept "
    "(ACTIVE_IND 0 = deleted in iQemo); soft deletes via SOURCE_PRESENT_IND. IQEMO_NOTES_FORMS_V1."
)

SCHEMA_FORM = StructType([
    _f("IQEMO_FORM_KEY", StringType(), "sha2 over PATIENT_ASSESSMENT_ID. MERGE key."),
    _f("PATIENT_ASSESSMENT_ID", IntegerType(), "iQemo PatientAssessmentID: native id of the completed form."),
    _f("ASSESSMENT_TYPE_ID", IntegerType(), "iQemo AssessmentTypeID: the form type."),
    _f("ASSESSMENT_TYPE_NAME", StringType(), "AssessmentType.Name, e.g. 7A Referral Form Oncology V2."),
    _f("ASSESSMENT_DT_TM", TimestampType(), "PatientAssessment.PatientAssessmentDate (UK wall-clock time)."),
    _f("PATIENT_REPORTED", BooleanType(), "iQemo flag: the form was patient-reported."),
    _f("FINAL_SCORE", DoubleType(), "PatientAssessment.FinalScore (empty on every form at landing)."),
    _f("FINAL_SCORE_TEXT", StringType(), "PatientAssessment.FinalScoreText (blank -> NULL)."),
    _f("VERSION_NUMBER", IntegerType(), "iQemo form version number."),
    _f("EXTERNAL_ID", StringType(), "iQemo ExternalID, when set."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("RECORDED_BY_USER_ID", IntegerType(), "iQemo user who completed the form (user table not landed)."),
    _f("UPDATED_BY_USER_ID", IntegerType(), "iQemo user who last updated it."),
    _f("DATE_DELETED", TimestampType(), "When the form was deleted in iQemo."),
    _f("DELETED", BooleanType(), "The form has a DateDeleted in iQemo."),
    _f("ACTIVE_IND", IntegerType(), "0 when DELETED, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "PatientAssessment.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "PatientAssessment.DateUpdated."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def ungraded_types():
    """Assessment types without a GradeLabel (the forms), with their names."""
    return spark.table(iq("assessment_type")).where(F.coalesce(F.trim(F.col("GradeLabel")), F.lit("")) == "").select(
        F.col("AssessmentTypeID").cast("int").alias("_AT_ID"), F.trim(F.col("Name")).alias("ASSESSMENT_TYPE_NAME"))


def build_form():
    """One row per iQemo assessment of an ungraded type, with its type and person."""
    a = spark.table(iq("patient_assessment")).alias("a")
    df = a.join(ungraded_types(), F.col("a.AssessmentTypeID").cast("int") == F.col("_AT_ID"), "inner")  # forms only
    df = df.withColumn("IQEMO_PATIENT_ID", F.col("a.PatientID").cast("int"))
    df = with_patient_link(df, "IQEMO_PATIENT_ID")
    deleted = F.col("a.DateDeleted").isNotNull()
    return df.select(
        F.col("a.PatientAssessmentID").cast("int").alias("PATIENT_ASSESSMENT_ID"),
        F.col("a.AssessmentTypeID").cast("int").alias("ASSESSMENT_TYPE_ID"), "ASSESSMENT_TYPE_NAME",
        F.col("a.PatientAssessmentDate").cast("timestamp").alias("ASSESSMENT_DT_TM"),
        F.col("a.PatientReported").cast("boolean").alias("PATIENT_REPORTED"),
        F.col("a.FinalScore").cast("double").alias("FINAL_SCORE"),
        blank_to_null(F.col("a.FinalScoreText")).alias("FINAL_SCORE_TEXT"),
        F.col("a.VersionNumber").cast("int").alias("VERSION_NUMBER"),
        blank_to_null(F.col("a.ExternalID")).alias("EXTERNAL_ID"),
        *IDENTITY_COLUMNS,
        F.col("a.UserID").cast("int").alias("RECORDED_BY_USER_ID"),
        F.col("a.UpdatedByUserID").cast("int").alias("UPDATED_BY_USER_ID"),
        F.col("a.DateDeleted").cast("timestamp").alias("DATE_DELETED"),
        deleted.alias("DELETED"), F.when(deleted, F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        F.col("a.DateCreated").cast("timestamp").alias("SOURCE_DATE_CREATED"),
        F.col("a.DateUpdated").cast("timestamp").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_form_response
# MAGIC
# MAGIC One row per answered or blank item of a form. `DATA_VALUE` is the answer as stored. Typed readings beside it:
# MAGIC
# MAGIC * **LOOKUP** items store a code; `ANSWER_OPTION_DESC` (with severity and score) is its text from
# MAGIC   `PatientAssessmentItemOption` for that item and code (IQEMO_FORM_ANSWER_DECODE_V1). No match leaves it NULL.
# MAGIC * **OPTIONS / MULTISELECT** store the chosen text (MULTISELECT as `a|b|`); `ANSWER_VALUES_JSON` lists the parts.
# MAGIC * **NUMBER** gives `VALUE_NUMBER`; **DATE** (`dd/MM/yyyy`) and **DATETIME** (`dd/MM/yyyy - HH:mm`) give
# MAGIC   `VALUE_DATETIME`. A value that does not parse stays only in `DATA_VALUE`.

# COMMAND ----------

FORM_RESPONSE_COMMENT = (
    "iQemo form answers: one row per PatientAssessmentItemScoreID of an ungraded form (one question and its answer): "
    "the item, its data type, section and position on the form, the answer as stored and typed readings of it (option "
    "text for coded answers, number, date, list), notes, and the course and cycle when recorded. Arm of silver "
    "clinical_form_response. Every source row kept (ACTIVE_IND 0 = item or form deleted in iQemo); soft deletes via "
    "SOURCE_PRESENT_IND. IQEMO_NOTES_FORMS_V1."
)

SCHEMA_FORM_RESPONSE = StructType([
    _f("IQEMO_FORM_RESPONSE_KEY", StringType(), "sha2 over PATIENT_ASSESSMENT_ITEM_SCORE_ID. MERGE key."),
    _f("PATIENT_ASSESSMENT_ITEM_SCORE_ID", IntegerType(), "iQemo PatientAssessmentItemScoreID: native id of the answer."),
    _f("PATIENT_ASSESSMENT_ID", IntegerType(), "iQemo PatientAssessmentID: the form (map_iqemo_form)."),
    _f("ASSESSMENT_TYPE_ID", IntegerType(), "iQemo AssessmentTypeID of the form."),
    _f("ASSESSMENT_TYPE_NAME", StringType(), "AssessmentType.Name of the form."),
    _f("ASSESSMENT_ITEM_ID", IntegerType(), "iQemo AssessmentItemID: the question."),
    _f("ITEM_NAME", StringType(), "AssessmentItem.Name: the question text, or an item code such as STC-GI1 on 7A referral forms."),
    _f("ITEM_LABEL", StringType(), "AssessmentItem.Label, when set."),
    _f("ITEM_CODE", StringType(), "AssessmentItem.Code, when set."),
    _f("ITEM_CATEGORY", StringType(), "AssessmentItem.Category, when set."),
    _f("ITEM_DATA_TYPE", StringType(), "AssessmentItem.DataType: LOOKUP, TEXT, TEXTAREA, DATE, DATETIME, MULTISELECT, OPTIONS, OPTIONSGRID, NUMBER, READONLY."),
    _f("ITEM_TYPE", StringType(), "AssessmentItem.Type, when set."),
    _f("ITEM_TERM_DEFINITION", StringType(), "AssessmentItem.TermDefinition, when set."),
    _f("SECTION", StringType(), "Heading the item sits under on the form template (AssessmentType.RazorCode); NULL when the template does not place it."),
    _f("ITEM_ORDER", IntegerType(), "Position of the item on the form template, 1-based; NULL when the template does not place it."),
    _f("QUESTION_SNOMED_CODE", StringType(), "IQEMO_SNOMED_MAP_V1: SNOMED CT concept the question records (3_lookup.omop.iqemo_form_question_map); NULL when not mapped."),
    _f("QUESTION_SNOMED_DISPLAY", StringType(), "UK preferred term of QUESTION_SNOMED_CODE."),
    _f("QUESTION_OMOP_CONCEPT_ID", LongType(), "OMOP standard concept of the question: the SNOMED concept when standard, else its Maps to target."),
    _f("QUESTION_SOURCE_CONCEPT_ID", LongType(), "OMOP concept id of QUESTION_SNOMED_CODE itself."),
    _f("QUESTION_MAP_STATUS", StringType(), "mapped / judge_rejected (Opus found no candidate naming the question, e.g. administrative or free-text fields) / not_mapped (the question was not in the mapping pass)."),
    _f("QUESTION_MAP_METHOD", StringType(), "embedding_llm_verified: text-embedding-3-large candidates, Opus 5.5 verified."),
    _f("QUESTION_MAP_RULE_ID", StringType(), "Mapping rule id, e.g. iqemo_snomed_map_v1:iqemo:llm_verified:text-embedding-3-large."),
    _f("QUESTION_MAP_VERSION", StringType(), "Verifier, model and prompt version of the mapping, with its policy hierarchy token."),
    _f("QUESTION_MAP_COSINE", DoubleType(), "text-embedding-3-large cosine between the question text and the chosen concept's nearest term."),
    _f("QUESTION_MAP_SCORING_MODEL", StringType(), "Embedding model that ranked the candidates."),
    _f("QUESTION_MAP_CANDIDATE_COUNT", IntegerType(), "Candidates shown to the verifier."),
    _f("QUESTION_MAP_CANDIDATE_SET_ID", StringType(), "sha256 of the candidate list shown to the verifier."),
    _f("QUESTION_MAP_REASON", StringType(), "The verifier's one-sentence reason (for a mapping or a rejection)."),
    _f("DATA_VALUE", StringType(), "The answer as stored (blank -> NULL). Free text on TEXT/TEXTAREA items: may name people."),
    _f("ANSWER_OPTION_DESC", StringType(), "IQEMO_FORM_ANSWER_DECODE_V1: PatientAssessmentItemOption.Description for this item and code (LOOKUP items); NULL when the option has no text (code 0, nothing chosen)."),
    _f("ANSWER_OPTION_SEVERITY", IntegerType(), "PatientAssessmentItemOption.Severity of the chosen option."),
    _f("ANSWER_OPTION_SCORE", IntegerType(), "PatientAssessmentItemOption.Score of the chosen option."),
    _f("ANSWER_VALUES_JSON", StringType(), "MULTISELECT answers as a JSON array of the chosen texts (split on |, blanks dropped)."),
    _f("VALUE_NUMBER", DoubleType(), "NUMBER items: the answer as a number when it parses."),
    _f("VALUE_DATETIME", TimestampType(), "DATE / DATETIME items: the answer as a timestamp when it parses (UK wall clock)."),
    _f("GRADE", IntegerType(), "PatientAssessmentItemScore.Grade (0 on every form item at landing)."),
    _f("NOTES", StringType(), "Free-text note on the item (blank -> NULL)."),
    _f("CHEMOTHERAPY_COURSE_ID", IntegerType(), "iQemo course the item was recorded against, when set."),
    _f("TREATMENT_CYCLE_ID", IntegerType(), "iQemo per-course cycle sequence, when set."),
    _f("CYCLE_DAY", IntegerType(), "Cycle day, when set."),
    _f("EPISODE_ID", IntegerType(), "iQemo treatment episode, when set."),
    _f("PATIENT_CONTACT_ID", IntegerType(), "iQemo patient contact, when set."),
    _f("CYCLE_ACTION_CRITERIA_ID", IntegerType(), "iQemo cycle action criteria, when set."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id (of the form)."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("RECORDED_BY_USER_ID", IntegerType(), "iQemo user who recorded the item (user table not landed)."),
    _f("DELETED", BooleanType(), "The item is deleted, or its form has a DateDeleted, in iQemo."),
    _f("ACTIVE_IND", IntegerType(), "0 when DELETED, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "PatientAssessmentItemScore.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "PatientAssessmentItemScore.DateUpdated."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def parsed_datetime(value, data_type):
    """DATE 'dd/MM/yyyy' or DATETIME 'dd/MM/yyyy - HH:mm' as a timestamp; NULL when it does not parse or is another type."""
    return (F.when(data_type == "DATE", F.expr(f"try_to_timestamp({value}, 'dd/MM/yyyy')"))
            .when(data_type == "DATETIME", F.expr(f"try_to_timestamp({value}, 'dd/MM/yyyy - HH:mm')")))


def build_form_response():
    """One row per item of an ungraded iQemo form, with its question, layout, answer readings and person."""
    s = spark.table(iq("patient_assessment_item_score")).alias("s")
    forms = spark.table(iq("patient_assessment")).select(
        F.col("PatientAssessmentID").alias("_PA_ID"), F.col("PatientID").cast("int").alias("IQEMO_PATIENT_ID"),
        F.col("AssessmentTypeID").cast("int").alias("ASSESSMENT_TYPE_ID"), F.col("DateDeleted").alias("_PA_DELETED"))
    items = spark.table(iq("assessment_item")).select(
        F.col("AssessmentItemID").cast("int").alias("_AI_ID"), F.trim(F.col("Name")).alias("ITEM_NAME"),
        blank_to_null(F.col("Label")).alias("ITEM_LABEL"), blank_to_null(F.col("Code")).alias("ITEM_CODE"),
        blank_to_null(F.col("Category")).alias("ITEM_CATEGORY"), F.upper(F.trim(F.col("DataType"))).alias("ITEM_DATA_TYPE"),
        blank_to_null(F.col("Type")).alias("ITEM_TYPE"), blank_to_null(F.col("TermDefinition")).alias("ITEM_TERM_DEFINITION"))
    options = spark.table(iq("patient_assessment_item_option")).select(
        F.col("AssessmentItemID").cast("int").alias("_OPT_ITEM_ID"), F.col("AssessmentItemGrade").cast("int").alias("_OPT_CODE"),
        blank_to_null(F.col("Description")).alias("ANSWER_OPTION_DESC"), F.col("Severity").cast("int").alias("ANSWER_OPTION_SEVERITY"),
        F.col("Score").cast("int").alias("ANSWER_OPTION_SCORE"))
    questions = spark.table(QUESTION_MAP).select(
        F.col("ASSESSMENT_ITEM_ID").cast("int").alias("_QM_ITEM_ID"),
        *[F.col(c).alias(f"QUESTION_{c}") for c in ("SNOMED_CODE", "SNOMED_DISPLAY", "OMOP_CONCEPT_ID", "SOURCE_CONCEPT_ID")],
        *[F.col(c).alias(f"QUESTION_MAP_{c.replace('MAP_', '')}") for c in (
            "MAP_STATUS", "MAP_METHOD", "MAP_RULE_ID", "MAP_VERSION", "MAP_COSINE", "SCORING_MODEL", "CANDIDATE_COUNT",
            "CANDIDATE_SET_ID", "REASON")])
    value = blank_to_null(F.col("s.DataValue"))
    df = (s.join(forms, F.col("s.PatientAssessmentID") == F.col("_PA_ID"), "inner")
          .join(ungraded_types(), F.col("ASSESSMENT_TYPE_ID") == F.col("_AT_ID"), "inner")          # forms only
          .join(items, F.col("s.AssessmentItemID").cast("int") == F.col("_AI_ID"), "left")
          .join(form_layout(), (F.col("ASSESSMENT_TYPE_ID") == F.col("_LAYOUT_TYPE_ID"))
                & (F.col("s.AssessmentItemID").cast("int") == F.col("_LAYOUT_ITEM_ID")), "left")
          .join(questions, F.col("s.AssessmentItemID").cast("int") == F.col("_QM_ITEM_ID"), "left")
          .join(options, (F.col("ITEM_DATA_TYPE") == "LOOKUP") & (F.col("s.AssessmentItemID").cast("int") == F.col("_OPT_ITEM_ID"))
                & (F.expr("try_cast(trim(s.DataValue) AS INT)") == F.col("_OPT_CODE")), "left"))
    df = with_patient_link(df, "IQEMO_PATIENT_ID")
    data_type = F.col("ITEM_DATA_TYPE")
    parts = F.filter(F.transform(F.split(F.coalesce(value, F.lit("")), r"\|"), lambda p: F.trim(p)), lambda p: p != "")
    deleted = F.coalesce(F.col("s.Deleted").cast("boolean"), F.lit(False)) | F.col("_PA_DELETED").isNotNull()
    return df.select(
        F.col("s.PatientAssessmentItemScoreID").cast("int").alias("PATIENT_ASSESSMENT_ITEM_SCORE_ID"),
        F.col("s.PatientAssessmentID").cast("int").alias("PATIENT_ASSESSMENT_ID"),
        "ASSESSMENT_TYPE_ID", "ASSESSMENT_TYPE_NAME",
        F.col("s.AssessmentItemID").cast("int").alias("ASSESSMENT_ITEM_ID"),
        "ITEM_NAME", "ITEM_LABEL", "ITEM_CODE", "ITEM_CATEGORY", "ITEM_DATA_TYPE", "ITEM_TYPE", "ITEM_TERM_DEFINITION",
        "SECTION", "ITEM_ORDER",
        "QUESTION_SNOMED_CODE", "QUESTION_SNOMED_DISPLAY", F.col("QUESTION_OMOP_CONCEPT_ID").cast("bigint").alias("QUESTION_OMOP_CONCEPT_ID"),
        F.col("QUESTION_SOURCE_CONCEPT_ID").cast("bigint").alias("QUESTION_SOURCE_CONCEPT_ID"),
        F.coalesce(F.col("QUESTION_MAP_STATUS"), F.lit("not_mapped")).alias("QUESTION_MAP_STATUS"),
        "QUESTION_MAP_METHOD", "QUESTION_MAP_RULE_ID", "QUESTION_MAP_VERSION",
        F.col("QUESTION_MAP_COSINE").cast("double").alias("QUESTION_MAP_COSINE"), "QUESTION_MAP_SCORING_MODEL",
        F.col("QUESTION_MAP_CANDIDATE_COUNT").cast("int").alias("QUESTION_MAP_CANDIDATE_COUNT"),
        "QUESTION_MAP_CANDIDATE_SET_ID", "QUESTION_MAP_REASON",
        value.alias("DATA_VALUE"),
        "ANSWER_OPTION_DESC", "ANSWER_OPTION_SEVERITY", "ANSWER_OPTION_SCORE",
        F.when((data_type == "MULTISELECT") & (F.size(parts) > 0), F.to_json(parts)).alias("ANSWER_VALUES_JSON"),
        F.when(data_type == "NUMBER", F.expr("try_cast(trim(s.DataValue) AS DOUBLE)")).alias("VALUE_NUMBER"),
        parsed_datetime("trim(s.DataValue)", data_type).alias("VALUE_DATETIME"),
        F.col("s.Grade").cast("int").alias("GRADE"), blank_to_null(F.col("s.Notes")).alias("NOTES"),
        F.col("s.ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("s.TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"),
        F.col("s.CycleDay").cast("int").alias("CYCLE_DAY"), F.col("s.EpisodeID").cast("int").alias("EPISODE_ID"),
        F.col("s.PatientContactID").cast("int").alias("PATIENT_CONTACT_ID"),
        F.col("s.CycleActionCriteriaID").cast("int").alias("CYCLE_ACTION_CRITERIA_ID"),
        *IDENTITY_COLUMNS,
        F.col("s.RecordedByUserID").cast("int").alias("RECORDED_BY_USER_ID"),
        deleted.alias("DELETED"), F.when(deleted, F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        F.col("s.DateCreated").cast("timestamp").alias("SOURCE_DATE_CREATED"),
        F.col("s.DateUpdated").cast("timestamp").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish

# COMMAND ----------

_link_sources = [iq("patient"), PERSON_ALIAS]
_note_sources = [iq("patient_note"), iq("patient_note_category")] + _link_sources
_form_sources = [iq("patient_assessment"), iq("assessment_type")] + _link_sources
_form_response_sources = [iq(n) for n in ("patient_assessment_item_score", "patient_assessment", "assessment_type",
                                          "assessment_item", "patient_assessment_item_option")] + [QUESTION_MAP] + _link_sources

for _target, _schema in [(T_IQEMO_NOTE, SCHEMA_NOTE), (T_IQEMO_FORM, SCHEMA_FORM),
                         (T_IQEMO_FORM_RESPONSE, SCHEMA_FORM_RESPONSE)]:
    assert_target_schema_compatible(_target, _schema)

results.append(publish(
    build_patient_note, T_IQEMO_NOTE, SCHEMA_NOTE, NOTE_COMMENT,
    ["PATIENT_NOTE_ID"], sources=_note_sources, key_name="PATIENT_NOTE_KEY",
))
results.append(publish(
    build_form, T_IQEMO_FORM, SCHEMA_FORM, FORM_COMMENT,
    ["PATIENT_ASSESSMENT_ID"], sources=_form_sources, key_name="IQEMO_FORM_KEY",
))
results.append(publish(
    build_form_response, T_IQEMO_FORM_RESPONSE, SCHEMA_FORM_RESPONSE, FORM_RESPONSE_COMMENT,
    ["PATIENT_ASSESSMENT_ITEM_SCORE_ID"], sources=_form_response_sources, key_name="IQEMO_FORM_RESPONSE_KEY",
))

