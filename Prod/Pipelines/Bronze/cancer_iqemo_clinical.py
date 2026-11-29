# Databricks notebook source
# MAGIC %md
# MAGIC # cancer_iqemo_clinical (IQEMO_CLINICAL_V1)
# MAGIC
# MAGIC iQemo diagnoses and staging, body measurements and graded toxicity assessments, from the tables landed on
# MAGIC 2026-11-26 (batch `iqemo_expansion_v1_20261126`). Phase 2 of the iQemo integration: these rows become new
# MAGIC arms of the shared silver tables `clinical_condition_stage`, `clinical_vital_sign` and `clinical_clinical_score`.
# MAGIC
# MAGIC **Runs only inside `cancer_pipeline`**, through `%run ./cancer_iqemo_clinical`, after `%run ./cancer_iqemo_sact`
# MAGIC (it reuses that notebook's `iq` and `with_patient_link`, and `cancer_pipeline`'s `publish`, `_f`, `RAW`,
# MAGIC `TARGET_SCHEMA` and `results`).
# MAGIC
# MAGIC | Table | Grain | Rows at build |
# MAGIC |---|---|---|
# MAGIC | `map_iqemo_diagnosis_staging` | one iQemo `EpisodediagnosisID`: a cancer diagnosis on a treatment episode, with its TNM, stage group, histology | about 12.4k |
# MAGIC | `map_iqemo_patient_measurement` | one `(PatientMeasurementID, MEASURE)`: weight, height, BMI and body surface area of one measurement record | about 188k |
# MAGIC | `map_iqemo_toxicity_grade` | one `PatientAssessmentItemScoreID` of a graded assessment type (a type with a `GradeLabel`: Common Toxicity Criteria, UKONS, CTCAE, ...) | about 5.8k |
# MAGIC
# MAGIC The R1 code-mapping lanes attach to all three (stage_diagnosis + stage_group; vital + vital_unit; score), so the
# MAGIC weekly resolver codes them like every other source. Bronze rules kept: every source row is published (iQemo
# MAGIC deletes with `ACTIVE_IND` = 0); identifiers are kept; lookups are joined as `*_DESC` columns beside the id.
# MAGIC iQemo stores UK wall-clock times; they are published as recorded.
# MAGIC
# MAGIC Not landed here: iQemo forms and checklists (referral forms, PAFs, pre-treatment checklists: 14k assessments
# MAGIC of question/answer items, no grade) wait for phase 3 with the notes; iQemo's derived dosing weights (ideal,
# MAGIC lean, adjusted, capped BSA) are formula outputs, not measurements.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, LongType, IntegerType, DoubleType, BooleanType, DateType, TimestampType

for _name in ("publish", "_f", "iq", "with_patient_link", "results", "_assert_columns"):
    assert _name in globals(), f"cancer_iqemo_clinical runs only via %run from cancer_pipeline after cancer_iqemo_sact; {_name} is missing"

T_IQEMO_DIAGNOSIS = f"{TARGET_SCHEMA}.map_iqemo_diagnosis_staging"
T_IQEMO_MEASUREMENT = f"{TARGET_SCHEMA}.map_iqemo_patient_measurement"
T_IQEMO_TOXICITY = f"{TARGET_SCHEMA}.map_iqemo_toxicity_grade"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight
# MAGIC
# MAGIC Every source must exist with the columns used below, and every id used as "one row per id" must be unique.
# MAGIC A broken assumption stops the run; nothing is deduplicated.

# COMMAND ----------

CLINICAL_COLUMNS = {
    "episode_diagnosis": ["EpisodediagnosisID", "EpisodeID", "PatientID", "DiagnosisID", "SubDiagnosisID", "DiagnosisDate",
                          "TStage", "NStage", "MStage", "StageGroupingID", "HistologyID", "DifferentiationID",
                          "MorphologyBehaviourID", "MetastaticSite", "MutationStatusID", "ReceptorStatusID", "Deleted",
                          "DateCreated", "DateUpdated"],
    "episode": ["EpisodeID", "CaseTypeID"],
    "diagnosis": ["DiagnosisID", "Description", "ICD10Code", "ICD10CodeDefault", "SNOMEDCode", "DiagnosisGroupID"],
    "sub_diagnosis": ["SubDiagnosisID", "Description", "ICD10Code", "SNOMEDCode", "Metastatic"],
    "diagnosis_group": ["DiagnosisGroupID", "Name"],
    "stage_grouping": ["StageGroupingID", "Value", "Description"],
    "histology": ["HistologyID", "Description", "ICDO3Code"],
    "differentiation": ["DifferentiationID", "Description"],
    "morphology_behaviour_code": ["MorphologyBehaviourCodeID", "Description"],
    "case_type": ["CaseTypeID", "Description"],
    "patient_measurement": ["PatientMeasurementID", "PatientID", "DateRecorded", "UserID", "Weight", "Height",
                            "BodyMassIndex", "SurfaceArea", "SurfaceAreaFormula", "Baseline", "ChangeFromBaseline",
                            "WeightChange", "HeightChange"],
    "patient_assessment": ["PatientAssessmentID", "PatientID", "AssessmentTypeID", "PatientAssessmentDate", "PatientReported",
                           "UserID", "DateCreated", "DateUpdated", "DateDeleted"],
    "patient_assessment_item_score": ["PatientAssessmentItemScoreID", "PatientAssessmentID", "AssessmentItemID", "Grade",
                                      "Notes", "ChemotherapyCourseID", "TreatmentCycleID", "CycleDay", "EpisodeID",
                                      "RecordedByUserID", "Deleted", "DateCreated", "DateUpdated"],
    "assessment_type": ["AssessmentTypeID", "Name", "GradeLabel"],
    "assessment_item": ["AssessmentItemID", "Name", "Category"],
}

CLINICAL_UNIQUE_KEYS = {
    "episode_diagnosis": ["EpisodediagnosisID"], "episode": ["EpisodeID"], "diagnosis": ["DiagnosisID"],
    "sub_diagnosis": ["SubDiagnosisID"], "diagnosis_group": ["DiagnosisGroupID"], "stage_grouping": ["StageGroupingID"],
    "histology": ["HistologyID"], "differentiation": ["DifferentiationID"],
    "morphology_behaviour_code": ["MorphologyBehaviourCodeID"], "case_type": ["CaseTypeID"],
    "patient_measurement": ["PatientMeasurementID"], "patient_assessment": ["PatientAssessmentID"],
    "patient_assessment_item_score": ["PatientAssessmentItemScoreID"], "assessment_type": ["AssessmentTypeID"],
    "assessment_item": ["AssessmentItemID"],
}

_missing = [iq(n) for n in CLINICAL_COLUMNS if not bronze_table_exists(iq(n))]
assert not _missing, f"IQEMO_CLINICAL_V1: missing sources {_missing}"
for _name, _cols in CLINICAL_COLUMNS.items():
    _assert_columns(iq(_name), _cols + ["ADC_UPDT"])


def _clinical_duplicate_grains():
    """Names of the sources whose declared key is not unique, from one UNION ALL query (not one per table)."""
    checks = [
        f"SELECT '{name}' AS src FROM (SELECT 1 FROM {iq(name)} GROUP BY {', '.join(keys)} HAVING count(*) > 1 LIMIT 1)"
        for name, keys in CLINICAL_UNIQUE_KEYS.items()
    ]
    return [r["src"] for r in spark.sql(" UNION ALL ".join(checks)).collect()]


_dups = _clinical_duplicate_grains()
assert not _dups, f"IQEMO_CLINICAL_V1: source grain violated in {_dups}; STOP, do not dedupe"
print("[PREFLIGHT] IQEMO_CLINICAL_V1 sources present, column contracts and grains hold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared pieces

# COMMAND ----------

def described(name, id_col, columns, prefix):
    """One iQemo lookup keyed by _LK_<prefix>_ID with its columns renamed <prefix>_<NAME> (strings trimmed).

    columns maps source column -> output suffix, e.g. {"Description": "DESC"}."""
    frame = spark.table(iq(name))
    types = dict(frame.dtypes)
    return frame.select(
        F.col(id_col).cast("int").alias(f"_LK_{prefix}_ID"),
        *[(F.trim(F.col(c)) if types[c] == "string" else F.col(c)).alias(f"{prefix}_{suffix}")
          for c, suffix in columns.items()],
    )


def join_described(df, lookup_frame, prefix, id_expr):
    """Left-join a described() lookup on id_expr and drop its internal id column."""
    return (df.join(lookup_frame, id_expr.cast("int") == lookup_frame[f"_LK_{prefix}_ID"], "left")
            .drop(f"_LK_{prefix}_ID"))


def blank_to_null(col):
    """A trimmed string, or NULL when it is empty."""
    return F.when(F.trim(col) != "", F.trim(col))


def icd10(col):
    """A trimmed ICD-10 code with the NHS X filler of a 3-character code dropped (C61X -> C61); NULL when blank."""
    return F.regexp_replace(blank_to_null(F.upper(col)), r"^([A-Z][0-9]{2})X$", "$1")


def snomed_id(col):
    """A SNOMED CT concept id when the value is a numeric SNOMED id (6-18 digits), else NULL."""
    text = F.trim(col.cast("string"))
    return F.when(text.rlike(r"^[0-9]{6,18}$"), text)


# The person columns every table carries, in the same order (with_patient_link adds the last four).
IDENTITY_COLUMNS = ["IQEMO_PATIENT_ID", "PERSON_ID", "link_status", "NHS_Number", "MRN"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_diagnosis_staging
# MAGIC
# MAGIC One row per iQemo episode diagnosis. The diagnosis code is ICD-10 (IQEMO_DIAGNOSIS_ICD10_V1, first present
# MAGIC wins): the sub-diagnosis ICD-10 code, else the diagnosis' default 4-character code (`ICD10CodeDefault`, e.g.
# MAGIC C509), else its 3-character category (`ICD10Code`, e.g. C50). NHS 4-character form pads a 3-character code
# MAGIC with X (C61X); the X is dropped (C61), the code the ICD-10 -> SNOMED lookup holds. iQemo's own SNOMED columns are carried when they
# MAGIC hold a SNOMED id (none of the diagnoses in use did at the landing). `STAGE_OF_DISEASE` is the stage group in the
# MAGIC ARIA form ("Stage III"), so both feeds share the stage-group mapping keys. Only 1% of rows carry a diagnosis
# MAGIC date; `EVENT_DT_TM` falls back to the record creation time and `EVENT_TIME_SOURCE` says which was used.

# COMMAND ----------

DIAGNOSIS_COMMENT = (
    "iQemo cancer diagnoses and staging: one row per EpisodediagnosisID (a diagnosis recorded on an iQemo treatment "
    "episode), with ICD-10 code (IQEMO_DIAGNOSIS_ICD10_V1), TNM as recorded, stage group, histology (ICD-O-3), "
    "differentiation and morphology behaviour. Third arm of silver clinical_condition_stage beside ARIA and "
    "Millennium. Every source row kept (ACTIVE_IND 0 = deleted in iQemo); soft deletes via SOURCE_PRESENT_IND. "
    "IQEMO_CLINICAL_V1."
)

SCHEMA_DIAGNOSIS = StructType([
    _f("DIAGNOSIS_STAGING_KEY", StringType(), "sha2 over EPISODE_DIAGNOSIS_ID. MERGE key."),
    _f("EPISODE_DIAGNOSIS_ID", IntegerType(), "iQemo EpisodediagnosisID: native id of the episode diagnosis."),
    _f("EPISODE_ID", IntegerType(), "iQemo treatment episode the diagnosis belongs to."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("DIAGNOSIS_ID", IntegerType(), "iQemo DiagnosisID (the tumour-site diagnosis picked on the episode)."),
    _f("DIAGNOSIS_DESC", StringType(), "Diagnosis.Description, e.g. Breast."),
    _f("DIAGNOSIS_GROUP_DESC", StringType(), "DiagnosisGroup.Name of the diagnosis."),
    _f("DIAGNOSIS_ICD10_CODE", StringType(), "Diagnosis.ICD10Code: 3-character ICD-10 category."),
    _f("DIAGNOSIS_ICD10_CODE_DEFAULT", StringType(), "Diagnosis.ICD10CodeDefault: the 4-character code iQemo defaults to."),
    _f("DIAGNOSIS_SNOMED_CODE", StringType(), "Diagnosis.SNOMEDCode when it is a SNOMED id."),
    _f("SUB_DIAGNOSIS_ID", IntegerType(), "iQemo SubDiagnosisID (a more specific diagnosis)."),
    _f("SUB_DIAGNOSIS_DESC", StringType(), "SubDiagnosis.Description."),
    _f("SUB_DIAGNOSIS_ICD10_CODE", StringType(), "SubDiagnosis.ICD10Code."),
    _f("SUB_DIAGNOSIS_SNOMED_CODE", StringType(), "SubDiagnosis.SNOMEDCode when it is a SNOMED id."),
    _f("SUB_DIAGNOSIS_METASTATIC", BooleanType(), "SubDiagnosis.Metastatic: the sub-diagnosis denotes metastatic disease."),
    _f("ICD10_CODE", StringType(), "IQEMO_DIAGNOSIS_ICD10_V1: sub-diagnosis ICD-10, else the diagnosis default code, else its category; the NHS X filler of a 3-character code dropped (C61X -> C61)."),
    _f("ICD10_CODE_SOURCE", StringType(), "Which of the three gave ICD10_CODE: sub_diagnosis / diagnosis_default / diagnosis_category."),
    _f("DIAGNOSIS_DISPLAY", StringType(), "Sub-diagnosis description, else diagnosis description."),
    _f("DIAGNOSIS_DATE", TimestampType(), "EpisodeDiagnosis.DiagnosisDate (filled on about 1% of rows)."),
    _f("EVENT_DT_TM", TimestampType(), "DIAGNOSIS_DATE, else the record creation time (EVENT_TIME_SOURCE)."),
    _f("EVENT_TIME_SOURCE", StringType(), "diagnosis_date or record_created: which time EVENT_DT_TM holds."),
    _f("T_STAGE", StringType(), "T category as recorded in iQemo (blank -> NULL)."),
    _f("N_STAGE", StringType(), "N category as recorded."),
    _f("M_STAGE", StringType(), "M category as recorded."),
    _f("TNM_TEXT", StringType(), "T, N and M joined as 'T3 N1 M0' from the recorded categories; NULL when none."),
    _f("STAGE_GROUPING_ID", IntegerType(), "iQemo StageGroupingID."),
    _f("STAGE_GROUPING_VALUE", StringType(), "StageGrouping.Value: 0, I, II, III or IV."),
    _f("STAGE_OF_DISEASE", StringType(), "The stage group in ARIA's form, 'Stage ' + value (e.g. Stage III); NULL without a stage group."),
    _f("HISTOLOGY_ID", IntegerType(), "iQemo HistologyID."),
    _f("HISTOLOGY_DESC", StringType(), "Histology.Description."),
    _f("HISTOLOGY_ICDO3_CODE", StringType(), "Histology.ICDO3Code: ICD-O-3 morphology code."),
    _f("DIFFERENTIATION_ID", IntegerType(), "iQemo DifferentiationID (tumour grade)."),
    _f("DIFFERENTIATION_DESC", StringType(), "Differentiation.Description."),
    _f("MORPHOLOGY_BEHAVIOUR_ID", IntegerType(), "iQemo MorphologyBehaviourID."),
    _f("MORPHOLOGY_BEHAVIOUR_DESC", StringType(), "MorphologyBehaviourCode.Description."),
    _f("METASTATIC_SITE", StringType(), "Metastatic site as recorded (free text)."),
    _f("MUTATION_STATUS_ID", IntegerType(), "iQemo MutationStatusID (lookup not landed)."),
    _f("RECEPTOR_STATUS_ID", IntegerType(), "iQemo ReceptorStatusID (lookup not landed)."),
    _f("CASE_TYPE_ID", IntegerType(), "Episode.CaseTypeID."),
    _f("CASE_TYPE_DESC", StringType(), "CaseType.Description of the episode."),
    _f("DELETED", BooleanType(), "Episode diagnosis deleted in iQemo."),
    _f("ACTIVE_IND", IntegerType(), "0 when deleted in iQemo, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "EpisodeDiagnosis.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "EpisodeDiagnosis.DateUpdated."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def build_diagnosis_staging():
    """One row per iQemo EpisodediagnosisID with decoded diagnosis, ICD-10 (IQEMO_DIAGNOSIS_ICD10_V1), TNM and stage."""
    x = spark.table(iq("episode_diagnosis")).alias("x")
    episode = spark.table(iq("episode")).select(F.col("EpisodeID").alias("_EP_ID"),
                                                F.col("CaseTypeID").cast("int").alias("CASE_TYPE_ID"))
    groups = described("diagnosis_group", "DiagnosisGroupID", {"Name": "DESC"}, "DIAGNOSIS_GROUP")
    diagnosis = described("diagnosis", "DiagnosisID", {"Description": "DESC", "ICD10Code": "ICD10_CODE",
                                                       "ICD10CodeDefault": "ICD10_CODE_DEFAULT",
                                                       "SNOMEDCode": "SNOMED_RAW", "DiagnosisGroupID": "GROUP_ID"},
                          "DIAGNOSIS")
    sub = described("sub_diagnosis", "SubDiagnosisID", {"Description": "DESC", "ICD10Code": "ICD10_CODE",
                                                        "SNOMEDCode": "SNOMED_RAW", "Metastatic": "METASTATIC"},
                    "SUB_DIAGNOSIS")
    df = x.join(episode, F.col("x.EpisodeID") == F.col("_EP_ID"), "left").drop("_EP_ID")
    df = join_described(df, diagnosis, "DIAGNOSIS", F.col("x.DiagnosisID"))
    df = join_described(df, groups, "DIAGNOSIS_GROUP", F.col("DIAGNOSIS_GROUP_ID"))
    df = join_described(df, sub, "SUB_DIAGNOSIS", F.col("x.SubDiagnosisID"))
    df = join_described(df, described("stage_grouping", "StageGroupingID", {"Value": "VALUE"}, "STAGE_GROUPING"),
                        "STAGE_GROUPING", F.col("x.StageGroupingID"))
    df = join_described(df, described("histology", "HistologyID", {"Description": "DESC", "ICDO3Code": "ICDO3_CODE"},
                                      "HISTOLOGY"), "HISTOLOGY", F.col("x.HistologyID"))
    df = join_described(df, described("differentiation", "DifferentiationID", {"Description": "DESC"}, "DIFFERENTIATION"),
                        "DIFFERENTIATION", F.col("x.DifferentiationID"))
    df = join_described(df, described("morphology_behaviour_code", "MorphologyBehaviourCodeID", {"Description": "DESC"},
                                      "MORPHOLOGY_BEHAVIOUR"), "MORPHOLOGY_BEHAVIOUR", F.col("x.MorphologyBehaviourID"))
    df = join_described(df, described("case_type", "CaseTypeID", {"Description": "DESC"}, "CASE_TYPE"),
                        "CASE_TYPE", F.col("CASE_TYPE_ID"))
    df = df.withColumn("IQEMO_PATIENT_ID", F.col("x.PatientID").cast("int"))
    df = with_patient_link(df, "IQEMO_PATIENT_ID")

    sub_icd, default_icd, category_icd = (icd10(F.col("SUB_DIAGNOSIS_ICD10_CODE")),
                                          icd10(F.col("DIAGNOSIS_ICD10_CODE_DEFAULT")),
                                          icd10(F.col("DIAGNOSIS_ICD10_CODE")))
    t_stage, n_stage, m_stage = (blank_to_null(F.col("x.TStage")), blank_to_null(F.col("x.NStage")),
                                 blank_to_null(F.col("x.MStage")))
    tnm = blank_to_null(F.concat_ws(" ", F.concat(F.lit("T"), t_stage), F.concat(F.lit("N"), n_stage),
                                    F.concat(F.lit("M"), m_stage)))
    stage_value = blank_to_null(F.col("STAGE_GROUPING_VALUE"))
    created = F.col("x.DateCreated").cast("timestamp")
    x_ = lambda name: F.col(f"x.{name}")  # noqa: E731  (source column of EpisodeDiagnosis)
    return df.select(
        x_("EpisodediagnosisID").cast("int").alias("EPISODE_DIAGNOSIS_ID"),
        x_("EpisodeID").cast("int").alias("EPISODE_ID"),
        *IDENTITY_COLUMNS,
        x_("DiagnosisID").cast("int").alias("DIAGNOSIS_ID"), "DIAGNOSIS_DESC", "DIAGNOSIS_GROUP_DESC",
        blank_to_null(F.col("DIAGNOSIS_ICD10_CODE")).alias("DIAGNOSIS_ICD10_CODE"),
        blank_to_null(F.col("DIAGNOSIS_ICD10_CODE_DEFAULT")).alias("DIAGNOSIS_ICD10_CODE_DEFAULT"),
        snomed_id(F.col("DIAGNOSIS_SNOMED_RAW")).alias("DIAGNOSIS_SNOMED_CODE"),
        x_("SubDiagnosisID").cast("int").alias("SUB_DIAGNOSIS_ID"), "SUB_DIAGNOSIS_DESC",
        sub_icd.alias("SUB_DIAGNOSIS_ICD10_CODE"),
        snomed_id(F.col("SUB_DIAGNOSIS_SNOMED_RAW")).alias("SUB_DIAGNOSIS_SNOMED_CODE"),
        F.col("SUB_DIAGNOSIS_METASTATIC").cast("boolean").alias("SUB_DIAGNOSIS_METASTATIC"),
        F.coalesce(sub_icd, default_icd, category_icd).alias("ICD10_CODE"),
        F.when(sub_icd.isNotNull(), F.lit("sub_diagnosis")).when(default_icd.isNotNull(), F.lit("diagnosis_default"))
        .when(category_icd.isNotNull(), F.lit("diagnosis_category")).alias("ICD10_CODE_SOURCE"),
        F.coalesce(blank_to_null(F.col("SUB_DIAGNOSIS_DESC")), blank_to_null(F.col("DIAGNOSIS_DESC"))).alias("DIAGNOSIS_DISPLAY"),
        x_("DiagnosisDate").cast("timestamp").alias("DIAGNOSIS_DATE"),
        F.coalesce(x_("DiagnosisDate").cast("timestamp"), created).alias("EVENT_DT_TM"),
        F.when(x_("DiagnosisDate").isNotNull(), F.lit("diagnosis_date")).when(created.isNotNull(), F.lit("record_created"))
        .alias("EVENT_TIME_SOURCE"),
        t_stage.alias("T_STAGE"), n_stage.alias("N_STAGE"), m_stage.alias("M_STAGE"), tnm.alias("TNM_TEXT"),
        x_("StageGroupingID").cast("int").alias("STAGE_GROUPING_ID"), stage_value.alias("STAGE_GROUPING_VALUE"),
        F.when(stage_value.isNotNull(), F.concat(F.lit("Stage "), stage_value)).alias("STAGE_OF_DISEASE"),
        x_("HistologyID").cast("int").alias("HISTOLOGY_ID"), "HISTOLOGY_DESC",
        blank_to_null(F.col("HISTOLOGY_ICDO3_CODE")).alias("HISTOLOGY_ICDO3_CODE"),
        x_("DifferentiationID").cast("int").alias("DIFFERENTIATION_ID"), "DIFFERENTIATION_DESC",
        x_("MorphologyBehaviourID").cast("int").alias("MORPHOLOGY_BEHAVIOUR_ID"), "MORPHOLOGY_BEHAVIOUR_DESC",
        blank_to_null(x_("MetastaticSite")).alias("METASTATIC_SITE"),
        x_("MutationStatusID").cast("int").alias("MUTATION_STATUS_ID"),
        x_("ReceptorStatusID").cast("int").alias("RECEPTOR_STATUS_ID"),
        "CASE_TYPE_ID", "CASE_TYPE_DESC",
        x_("Deleted").cast("boolean").alias("DELETED"),
        F.when(F.coalesce(x_("Deleted").cast("boolean"), F.lit(False)), F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        created.alias("SOURCE_DATE_CREATED"), x_("DateUpdated").cast("timestamp").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_patient_measurement
# MAGIC
# MAGIC One row per measure of an iQemo measurement record (the height/weight taken for dosing), so each row carries
# MAGIC one value and one code: the R1 vital lanes key one code per row. A measure with no value is not a row.
# MAGIC SNOMED codes are fixed per measure (IQEMO_MEASUREMENT_CODE_V1, checked against `3_lookup.omop.concept` at
# MAGIC build: 27113001 body weight, 50373000 body height, 60621009 body mass index, 301898006 body surface area).
# MAGIC iQemo records kg, cm, kg/m2 and m2. `UNIT` names them in words (kilogram, centimetre, kilogram/square metre,
# MAGIC square metre), the form the shared vital unit lookup is keyed on, and `UNIT_UCUM` carries the UCUM code.

# COMMAND ----------

# (MEASURE, source column, display, unit in words, UCUM unit, SNOMED id): the measures published, in this order.
MEASURES = [
    ("weight", "Weight", "Body weight", "kilogram", "kg", "27113001"),
    ("height", "Height", "Body height", "centimetre", "cm", "50373000"),
    ("bmi", "BodyMassIndex", "Body mass index", "kilogram/square metre", "kg/m2", "60621009"),
    ("bsa", "SurfaceArea", "Body surface area", "square metre", "m2", "301898006"),
]

_measure_concepts = spark.sql(
    "SELECT concept_code FROM `3_lookup`.omop.concept WHERE vocabulary_id = 'SNOMED' AND invalid_reason IS NULL "
    f"AND concept_code IN ({', '.join(repr(m[5]) for m in MEASURES)})").collect()
assert len(_measure_concepts) == len(MEASURES), "IQEMO_MEASUREMENT_CODE_V1: a measure's SNOMED id is not a valid concept"

MEASUREMENT_COMMENT = (
    "iQemo body measurements: one row per (PatientMeasurementID, MEASURE) for weight, height, body mass index and "
    "body surface area recorded for SACT dosing, with the SNOMED code of the measure (IQEMO_MEASUREMENT_CODE_V1). "
    "Arm of silver clinical_vital_sign. Every measurement record with a value kept; soft deletes via "
    "SOURCE_PRESENT_IND. IQEMO_CLINICAL_V1."
)

SCHEMA_MEASUREMENT = StructType([
    _f("MEASUREMENT_KEY", StringType(), "sha2 over (PATIENT_MEASUREMENT_ID, MEASURE). MERGE key."),
    _f("PATIENT_MEASUREMENT_ID", IntegerType(), "iQemo PatientMeasurementID: native id of the measurement record."),
    _f("MEASURE", StringType(), "weight / height / bmi / bsa."),
    _f("MEASURE_DISPLAY", StringType(), "Body weight / Body height / Body mass index / Body surface area."),
    _f("VALUE_NUMBER", DoubleType(), "The measured (or, for BMI and BSA, iQemo-calculated) value, as recorded."),
    _f("UNIT", StringType(), "The unit in words: kilogram / centimetre / kilogram/square metre / square metre."),
    _f("UNIT_UCUM", StringType(), "The UCUM code of the unit: kg / cm / kg/m2 / m2."),
    _f("SNOMED_CODE", StringType(), "SNOMED CT id of the measure (IQEMO_MEASUREMENT_CODE_V1)."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("DATE_RECORDED", TimestampType(), "PatientMeasurement.DateRecorded (UK wall-clock time)."),
    _f("RECORDED_BY_USER_ID", IntegerType(), "iQemo user who recorded it (UserID; user table not landed)."),
    _f("BASELINE_IND", BooleanType(), "iQemo flag: this record is the patient's baseline measurement."),
    _f("CHANGE_FROM_BASELINE", DoubleType(), "iQemo ChangeFromBaseline (weight rows only)."),
    _f("CHANGE_FROM_PREVIOUS", DoubleType(), "iQemo WeightChange or HeightChange for the weight and height rows."),
    _f("SURFACE_AREA_FORMULA", IntegerType(), "iQemo SurfaceAreaFormula (bsa rows only)."),
    _f("ACTIVE_IND", IntegerType(), "Always 1: iQemo measurements carry no delete flag."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def build_patient_measurement():
    """One row per (PatientMeasurementID, measure) with a value, unpivoted from the iQemo measurement record."""
    m = spark.table(iq("patient_measurement")).withColumn("IQEMO_PATIENT_ID", F.col("PatientID").cast("int"))
    m = with_patient_link(m, "IQEMO_PATIENT_ID")
    measures = F.array(*[
        F.struct(F.lit(measure).alias("MEASURE"), F.lit(display).alias("MEASURE_DISPLAY"),
                 F.col(column).cast("double").alias("VALUE_NUMBER"), F.lit(unit).alias("UNIT"),
                 F.lit(ucum).alias("UNIT_UCUM"), F.lit(snomed).alias("SNOMED_CODE"))
        for measure, column, display, unit, ucum, snomed in MEASURES])
    rows = m.withColumn("_m", F.explode(measures)).where(F.col("_m.VALUE_NUMBER").isNotNull())
    measure = F.col("_m.MEASURE")
    return rows.select(
        F.col("PatientMeasurementID").cast("int").alias("PATIENT_MEASUREMENT_ID"),
        "_m.MEASURE", "_m.MEASURE_DISPLAY", "_m.VALUE_NUMBER", "_m.UNIT", "_m.UNIT_UCUM", "_m.SNOMED_CODE",
        *IDENTITY_COLUMNS,
        F.col("DateRecorded").cast("timestamp").alias("DATE_RECORDED"),
        F.col("UserID").cast("int").alias("RECORDED_BY_USER_ID"),
        F.col("Baseline").cast("boolean").alias("BASELINE_IND"),
        F.when(measure == "weight", F.col("ChangeFromBaseline").cast("double")).alias("CHANGE_FROM_BASELINE"),
        F.when(measure == "weight", F.col("WeightChange").cast("double"))
        .when(measure == "height", F.col("HeightChange").cast("double")).alias("CHANGE_FROM_PREVIOUS"),
        F.when(measure == "bsa", F.col("SurfaceAreaFormula").cast("int")).alias("SURFACE_AREA_FORMULA"),
        F.lit(1).alias("ACTIVE_IND"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_iqemo_toxicity_grade
# MAGIC
# MAGIC One row per item score of a graded assessment: an assessment type iQemo gives a `GradeLabel` (Common
# MAGIC Toxicity Criteria, UKONS, CTCAE and the rheumatology indices BASDAI and HAQ-DI). Each row is one criterion
# MAGIC (e.g. Vomiting) with its grade 0-4, the assessment it belongs to and, where recorded, the course and cycle.

# COMMAND ----------

TOXICITY_COMMENT = (
    "iQemo graded assessments: one row per PatientAssessmentItemScoreID of an assessment type with a GradeLabel "
    "(Common Toxicity Criteria, UKONS, CTCAE, ...): one criterion such as Vomiting with its grade, the assessment, "
    "and the course and cycle when recorded. Arm of silver clinical_clinical_score. Every graded item kept "
    "(ACTIVE_IND 0 = item or assessment deleted in iQemo); soft deletes via SOURCE_PRESENT_IND. IQEMO_CLINICAL_V1."
)

SCHEMA_TOXICITY = StructType([
    _f("TOXICITY_GRADE_KEY", StringType(), "sha2 over PATIENT_ASSESSMENT_ITEM_SCORE_ID. MERGE key."),
    _f("PATIENT_ASSESSMENT_ITEM_SCORE_ID", IntegerType(), "iQemo PatientAssessmentItemScoreID: native id of the graded item."),
    _f("PATIENT_ASSESSMENT_ID", IntegerType(), "iQemo PatientAssessmentID: the assessment the item belongs to."),
    _f("ASSESSMENT_TYPE_ID", IntegerType(), "iQemo AssessmentTypeID."),
    _f("ASSESSMENT_TYPE_NAME", StringType(), "AssessmentType.Name, e.g. Common Toxicity Criteria."),
    _f("GRADE_LABEL", StringType(), "AssessmentType.GradeLabel, e.g. Toxicity Grade."),
    _f("ASSESSMENT_ITEM_ID", IntegerType(), "iQemo AssessmentItemID: the criterion."),
    _f("ASSESSMENT_ITEM_NAME", StringType(), "AssessmentItem.Name, e.g. Vomiting."),
    _f("ASSESSMENT_ITEM_CATEGORY", StringType(), "AssessmentItem.Category."),
    _f("GRADE", IntegerType(), "Grade recorded for the criterion (0 = none)."),
    _f("NOTES", StringType(), "Free-text note on the item."),
    _f("ASSESSMENT_DT_TM", TimestampType(), "PatientAssessment.PatientAssessmentDate (UK wall-clock time)."),
    _f("PATIENT_REPORTED", BooleanType(), "iQemo flag: the assessment was patient-reported."),
    _f("CHEMOTHERAPY_COURSE_ID", IntegerType(), "iQemo course the item was recorded against, when set."),
    _f("TREATMENT_CYCLE_ID", IntegerType(), "iQemo per-course cycle sequence, when set."),
    _f("CYCLE_DAY", IntegerType(), "Cycle day, when set."),
    _f("EPISODE_ID", IntegerType(), "iQemo treatment episode, when set."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("RECORDED_BY_USER_ID", IntegerType(), "iQemo user who recorded the item (user table not landed)."),
    _f("DELETED", BooleanType(), "The item is deleted, or its assessment has a DateDeleted, in iQemo."),
    _f("ACTIVE_IND", IntegerType(), "0 when DELETED, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "PatientAssessmentItemScore.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "PatientAssessmentItemScore.DateUpdated."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def build_toxicity_grade():
    """One row per item score of a graded iQemo assessment type, with its assessment, criterion and person."""
    s = spark.table(iq("patient_assessment_item_score")).alias("s")
    a = spark.table(iq("patient_assessment")).select(
        F.col("PatientAssessmentID").alias("_PA_ID"), F.col("PatientID").cast("int").alias("IQEMO_PATIENT_ID"),
        F.col("AssessmentTypeID").cast("int").alias("ASSESSMENT_TYPE_ID"),
        F.col("PatientAssessmentDate").cast("timestamp").alias("ASSESSMENT_DT_TM"),
        F.col("PatientReported").cast("boolean").alias("PATIENT_REPORTED"),
        F.col("DateDeleted").alias("_PA_DELETED"))
    types = spark.table(iq("assessment_type")).where(F.trim(F.col("GradeLabel")) != "").select(
        F.col("AssessmentTypeID").cast("int").alias("_AT_ID"), F.trim(F.col("Name")).alias("ASSESSMENT_TYPE_NAME"),
        F.trim(F.col("GradeLabel")).alias("GRADE_LABEL"))
    items = spark.table(iq("assessment_item")).select(
        F.col("AssessmentItemID").cast("int").alias("_AI_ID"), F.trim(F.col("Name")).alias("ASSESSMENT_ITEM_NAME"),
        F.trim(F.col("Category")).alias("ASSESSMENT_ITEM_CATEGORY"))
    df = (s.join(a, F.col("s.PatientAssessmentID") == F.col("_PA_ID"), "inner")
          .join(types, F.col("ASSESSMENT_TYPE_ID") == F.col("_AT_ID"), "inner")      # graded types only
          .join(items, F.col("s.AssessmentItemID").cast("int") == F.col("_AI_ID"), "left"))
    df = with_patient_link(df, "IQEMO_PATIENT_ID")
    deleted = F.coalesce(F.col("s.Deleted").cast("boolean"), F.lit(False)) | F.col("_PA_DELETED").isNotNull()
    return df.select(
        F.col("s.PatientAssessmentItemScoreID").cast("int").alias("PATIENT_ASSESSMENT_ITEM_SCORE_ID"),
        F.col("s.PatientAssessmentID").cast("int").alias("PATIENT_ASSESSMENT_ID"),
        "ASSESSMENT_TYPE_ID", "ASSESSMENT_TYPE_NAME", "GRADE_LABEL",
        F.col("s.AssessmentItemID").cast("int").alias("ASSESSMENT_ITEM_ID"), "ASSESSMENT_ITEM_NAME", "ASSESSMENT_ITEM_CATEGORY",
        F.col("s.Grade").cast("int").alias("GRADE"), blank_to_null(F.col("s.Notes")).alias("NOTES"),
        "ASSESSMENT_DT_TM", "PATIENT_REPORTED",
        F.col("s.ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("s.TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"),
        F.col("s.CycleDay").cast("int").alias("CYCLE_DAY"), F.col("s.EpisodeID").cast("int").alias("EPISODE_ID"),
        *IDENTITY_COLUMNS,
        F.col("s.RecordedByUserID").cast("int").alias("RECORDED_BY_USER_ID"),
        deleted.alias("DELETED"), F.when(deleted, F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        F.col("s.DateCreated").cast("timestamp").alias("SOURCE_DATE_CREATED"),
        F.col("s.DateUpdated").cast("timestamp").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish
# MAGIC
# MAGIC The R1 lane columns (`STAGE_*`, `VITAL_*`, `SCORE_*` mapping, key and components) are not built here: the
# MAGIC weekly `r1_mapping_resolver` and `r1_mapping_attach` tasks own them, and `publish` assigns only this builder's
# MAGIC own columns, so a re-publish never clears them.

# COMMAND ----------

_link_sources = [iq("patient"), PERSON_ALIAS]
_diagnosis_sources = [iq(n) for n in ("episode_diagnosis", "episode", "diagnosis", "sub_diagnosis", "diagnosis_group",
                                      "stage_grouping", "histology", "differentiation", "morphology_behaviour_code",
                                      "case_type")] + _link_sources
_measurement_sources = [iq("patient_measurement")] + _link_sources
_toxicity_sources = [iq(n) for n in ("patient_assessment_item_score", "patient_assessment", "assessment_type",
                                     "assessment_item")] + _link_sources

for _target, _schema in [(T_IQEMO_DIAGNOSIS, SCHEMA_DIAGNOSIS), (T_IQEMO_MEASUREMENT, SCHEMA_MEASUREMENT),
                         (T_IQEMO_TOXICITY, SCHEMA_TOXICITY)]:
    assert_target_schema_compatible(_target, _schema)

results.append(publish(
    build_diagnosis_staging, T_IQEMO_DIAGNOSIS, SCHEMA_DIAGNOSIS, DIAGNOSIS_COMMENT,
    ["EPISODE_DIAGNOSIS_ID"], sources=_diagnosis_sources, key_name="DIAGNOSIS_STAGING_KEY",
))
results.append(publish(
    build_patient_measurement, T_IQEMO_MEASUREMENT, SCHEMA_MEASUREMENT, MEASUREMENT_COMMENT,
    ["PATIENT_MEASUREMENT_ID", "MEASURE"], sources=_measurement_sources, key_name="MEASUREMENT_KEY",
))
results.append(publish(
    build_toxicity_grade, T_IQEMO_TOXICITY, SCHEMA_TOXICITY, TOXICITY_COMMENT,
    ["PATIENT_ASSESSMENT_ITEM_SCORE_ID"], sources=_toxicity_sources, key_name="TOXICITY_GRADE_KEY",
))

