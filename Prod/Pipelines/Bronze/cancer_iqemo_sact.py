# Databricks notebook source
# MAGIC %md
# MAGIC # cancer_iqemo_sact (IQEMO_SACT_V1)
# MAGIC
# MAGIC iQemo drug administrations, dose versions and cycle detail, from the 58 tables landed on
# MAGIC 2026-11-26 (batch `iqemo_expansion_v1_20261126`).
# MAGIC
# MAGIC **Runs only inside `cancer_pipeline`**, through `%run ./cancer_iqemo_sact`, after the drug term map and
# MAGIC `map_cancer_treatment` are published. It reuses that notebook's `publish`, `_f`, `iqemo_patient_link`,
# MAGIC `split_drugs`, `iqemo_drug_name_text`, `T_TERM_MAP`, `RAW`, `TARGET_SCHEMA` and `results`.
# MAGIC
# MAGIC | Table | Grain | Rows at build |
# MAGIC |---|---|---|
# MAGIC | `map_cancer_drug_administration` | one iQemo `DiaryEntryDrugID`: a drug line on a treatment appointment, whatever its status | about 1.48M |
# MAGIC | `map_cancer_drug_dose_change` | one iQemo `DiaryEntryDrugDoseID`: one version of an administration's dose | about 1.75M |
# MAGIC | `map_cancer_treatment_cycle_detail` | one `(CHEMOTHERAPY_COURSE_ID, TREATMENT_CYCLE_ID)`: treatment intent and decoded cycle codes, beside `map_cancer_treatment_cycle` | about 0.33M |
# MAGIC
# MAGIC Bronze rules kept: every source row is published (not given, cancelled and deleted rows included, with their
# MAGIC flags; `ACTIVE_IND` = 0 marks iQemo deletes so silver's ACTIVE_ROWS_V1 rule leaves them out); identifiers are kept; lookups are joined as `*_DESC` columns beside the ID; codes are best effort with
# MAGIC the rule that produced them. Audit plumbing (lock users, label print counters, `ChangeID`, binary
# MAGIC `VersionTimeStamp`) is not carried.

# COMMAND ----------

import re

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StringType, LongType, IntegerType, DoubleType, BooleanType, DateType, TimestampType
from pyspark.sql.window import Window

for _name in ("publish", "_f", "iqemo_patient_link", "split_drugs", "iqemo_drug_name_text", "T_TERM_MAP", "results"):
    assert _name in globals(), f"cancer_iqemo_sact runs only via %run from cancer_pipeline; {_name} is missing"


def iq(name):
    """Full name of an iQemo raw table, e.g. iq('drug') -> 4_prod.raw.iqemo_drug."""
    return f"{RAW}.iqemo_{name}"


T_DRUG_ADMIN = f"{TARGET_SCHEMA}.map_cancer_drug_administration"
T_DOSE_CHANGE = f"{TARGET_SCHEMA}.map_cancer_drug_dose_change"
T_CYCLE_DETAIL = f"{TARGET_SCHEMA}.map_cancer_treatment_cycle_detail"
# IQEMO_SNOMED_MAP_V1: the SNOMED route of administration of each iQemo route (Opus-verified mapping, one row per
# route id, provenance on the row). iQemo's own route SNOMED column is empty on every route.
ROUTE_MAP = "3_lookup.omop.iqemo_route_snomed_map"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preflight
# MAGIC
# MAGIC Every source must exist with the columns used below, and every join key used as "one row per id" must be
# MAGIC unique. A broken assumption stops the run; nothing is deduplicated.

# COMMAND ----------

SACT_COLUMNS = {
    "diary_entry_drug": ["DiaryEntryDrugID", "DiaryEntryID", "DrugID", "Given", "GivenTimeStamp", "StartTime", "EndTime",
                         "CurrentPrescribedDose", "CurrentCalculatedDose", "CurrentDoseUnitID", "CycleEventDrugID",
                         "Deleted", "Cancelled", "DateCreated", "DateUpdated"],
    "diary_entry": ["DiaryEntryID", "PatientID", "StartDate", "EndDate", "Cancelled", "Deleted", "Arrived", "PatientLeft"],
    "treatment_cycle_diary_entry": ["DiaryEntryID", "ChemotherapyCourseID", "TreatmentCycleID", "EpisodeID", "CycleDay"],
    "drug": ["DrugID", "Name", "VTMID", "VPID", "APID", "BNFCode", "DrugCategoryID", "ClinicalTrial"],
    "diary_entry_drug_dose": ["DiaryEntryDrugDoseID", "DiaryEntryDrugID", "DiaryEntryID", "DrugID", "PrescribedDose",
                              "CalculatedDose", "DoseUnitID", "DoseChangeReasonID", "DateChanged", "CurrentDose"],
    "prescribed_drug_virtual_drug_product": ["PrescribedDrugVirtualDrugProductID", "DiaryEntryDrugID", "VirtualDrugProductID",
                                             "TabletSize", "Quantity"],
    "virtual_drug_product": ["VirtualDrugProductID", "VPID", "ProductName"],
    "cycle_event_drug": ["CycleEventDrugID", "CycleEventID", "DoseCap", "TrialDrug"],
    "cycle_event": ["CycleEventID", "CycleDay"],
    "cycle_event_drug_dose": ["CycleEventDrugID", "DoseID"],
    "dose": ["DoseID", "DoseValue", "DoseUnitID"],
    "treatment_cycle": ["ChemotherapyCourseID", "TreatmentCycleID", "PerformanceStatusAdultID", "PerformanceStatusYoungPersonID",
                        "CancellationReasonID", "TreatmentResponseID", "CaseTypeID"],
    "chemotherapy_course": ["ChemotherapyCourseID", "LineOfTreatmentID"],
    "treatment_cycle_treatment_intent": ["TreatmentCycleTreatmentIntentID", "ChemotherapyCourseID", "TreatmentCycleID",
                                         "TreatmentIntentID"],
    "patient": ["PatientID"],
}

# Lookups: (table, id column, columns carried). Each id must be unique in its lookup.
SACT_LOOKUPS = {
    "administration_status": ("AdministrationStatusID", ["Description"]),
    "route": ("RouteID", ["Name", "SNOMEDCTCode", "NationalCode"]),
    "dose_unit": ("DoseUnitID", ["UnitPrescribed", "UnitCalculated", "NationalCode"]),
    "drug_form": ("DrugFormID", ["Description"]),
    "frequency_code": ("FrequencyCodeID", ["Code"]),
    "duration_unit": ("DurationUnitID", ["Description"]),
    "calculation": ("CalculationID", ["Name"]),
    "drug_category": ("DrugCategoryID", ["Name"]),
    "drug_not_given_reason": ("DrugNotGivenReasonID", ["Description"]),
    "drug_removal_reason": ("DrugRemovalReasonID", ["Description"]),
    "hold_item_reason": ("HoldItemReasonID", ["Description"]),
    "dose_change_reason": ("DoseChangeReasonID", ["Description"]),
    "cancellation_reason": ("CancellationReasonID", ["Description", "PlannedTreatmentChangeCode"]),
    "treatment_intent": ("TreatmentIntentID", ["Description", "Sact3Code", "IsPalliativeIntent"]),
    "performance_status_adult": ("PerformanceStatusAdultID", ["Description"]),
    "performance_status_young_person": ("PerformanceStatusYoungPersonID", ["Description"]),
    "treatment_response": ("TreatmentResponseID", ["Description"]),
    "line_of_treatment": ("LineOfTreatmentID", ["Description"]),
    "case_type": ("CaseTypeID", ["Description"]),
}

# Source grains this notebook relies on (checked, never repaired).
SACT_UNIQUE_KEYS = {
    "diary_entry_drug": ["DiaryEntryDrugID"],
    "diary_entry": ["DiaryEntryID"],
    "treatment_cycle_diary_entry": ["DiaryEntryID"],
    "drug": ["DrugID"],
    "diary_entry_drug_dose": ["DiaryEntryDrugDoseID"],
    "prescribed_drug_virtual_drug_product": ["PrescribedDrugVirtualDrugProductID"],
    "virtual_drug_product": ["VirtualDrugProductID"],
    "cycle_event_drug": ["CycleEventDrugID"],
    "cycle_event": ["CycleEventID"],
    "cycle_event_drug_dose": ["CycleEventDrugID"],
    "dose": ["DoseID"],
    "treatment_cycle": ["ChemotherapyCourseID", "TreatmentCycleID"],
    "chemotherapy_course": ["ChemotherapyCourseID"],
    "treatment_cycle_treatment_intent": ["TreatmentCycleTreatmentIntentID"],
}
SACT_UNIQUE_KEYS.update({name: [id_col] for name, (id_col, _) in SACT_LOOKUPS.items()})

_missing = [iq(n) for n in list(SACT_COLUMNS) + list(SACT_LOOKUPS) if not bronze_table_exists(iq(n))]
assert not _missing, f"IQEMO_SACT_V1: missing sources {_missing}"
for _name, _cols in SACT_COLUMNS.items():
    _assert_columns(iq(_name), _cols + ["ADC_UPDT"])
for _name, (_id, _cols) in SACT_LOOKUPS.items():
    _assert_columns(iq(_name), [_id] + _cols)


def _sact_duplicate_grains():
    """Names of the sources whose declared key is not unique, from one UNION ALL query (not one per table)."""
    checks = [
        f"SELECT '{name}' AS src FROM (SELECT 1 FROM {iq(name)} GROUP BY {', '.join(keys)} HAVING count(*) > 1 LIMIT 1)"
        for name, keys in SACT_UNIQUE_KEYS.items()
    ]
    return [r["src"] for r in spark.sql(" UNION ALL ".join(checks)).collect()]


_dups = _sact_duplicate_grains()
assert not _dups, f"IQEMO_SACT_V1: source grain violated in {_dups}; STOP, do not dedupe"
print("[PREFLIGHT] IQEMO_SACT_V1 sources present, column contracts and grains hold")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Shared pieces

# COMMAND ----------

def lookup(name, prefix):
    """One iQemo lookup as (<prefix>_ID, <prefix>_<COLUMN>...) with descriptions trimmed, ready to left-join.

    The id column is renamed to _LK_<prefix>_ID (internal, dropped after the join, so it never clashes with the
    row's own <prefix>_ID) and each carried column to <prefix>_<UPPER_SNAKE>; Description/Name become <prefix>_DESC.
    """
    id_col, cols = SACT_LOOKUPS[name]

    def out_name(col):
        """Output column name for one carried lookup column."""
        if col in ("Description", "Name"):
            return f"{prefix}_DESC"
        return f"{prefix}_" + re.sub(r"(?<!^)(?=[A-Z][a-z])", "_", col).upper()

    frame = spark.table(iq(name))
    return frame.select(
        F.col(id_col).cast("int").alias(f"_LK_{prefix}_ID"),
        *[(F.trim(F.col(c)) if dict(frame.dtypes)[c] == "string" else F.col(c)).alias(out_name(c)) for c in cols],
    )


def with_lookup(df, name, prefix, id_expr):
    """Left-join lookup(name, prefix) to df on id_expr; the lookup's internal id column is dropped after the join."""
    lk = lookup(name, prefix)
    return df.join(lk, id_expr.cast("int") == lk[f"_LK_{prefix}_ID"], "left").drop(f"_LK_{prefix}_ID")


def patient_link_by_iqemo_id():
    """The cancer_pipeline iQemo person link (MRN pools + NHS number), keyed by integer iQemo PatientID."""
    return iqemo_patient_link().select(
        F.col("source_patient_id").cast("int").alias("_LINK_PATIENT_ID"),
        "PERSON_ID", "link_status", "NHS_Number", "MRN",
    )


def route_snomed_map():
    """IQEMO_SNOMED_MAP_V1: the mapped SNOMED route per iQemo route id (mapped rows only), columns prefixed _RM_."""
    return (spark.table(ROUTE_MAP).where(F.col("MAP_STATUS") == "mapped")
            .select(F.col("ROUTE_ID").cast("int").alias("_RM_ROUTE_ID"), F.col("SNOMED_CODE").alias("_RM_SNOMED_CODE"),
                    F.col("SNOMED_DISPLAY").alias("_RM_SNOMED_DISPLAY"), F.col("MAP_METHOD").alias("_RM_METHOD"),
                    F.col("MAP_RULE_ID").alias("_RM_RULE_ID"), F.col("MAP_VERSION").alias("_RM_VERSION"),
                    F.col("MAP_COSINE").cast("double").alias("_RM_COSINE")))


def with_patient_link(df, patient_col):
    """Add PERSON_ID, link_status, NHS_Number, MRN from the iQemo PatientID in patient_col; no match -> UNLINKED."""
    link = patient_link_by_iqemo_id()
    return (
        df.join(link, F.col(patient_col) == link["_LINK_PATIENT_ID"], "left")
        .drop("_LINK_PATIENT_ID")
        .withColumn("link_status", F.coalesce(F.col("link_status"), F.lit("UNLINKED")))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Drug coding (IQEMO_DRUG_CODING_V1)
# MAGIC
# MAGIC One row per iQemo `DrugID`. Rules, first match wins:
# MAGIC
# MAGIC 1. **`IQEMO_VTM_SNOMED_MAPS_TO_V1`**: `VTMID` is a numeric SNOMED id held as a SNOMED concept in
# MAGIC    `3_lookup.omop.concept` (the "-containing product" concept). Its valid `Maps to` standard concept is the
# MAGIC    drug concept. More than one distinct target (a combination product) gives status `MULTI_INGREDIENT`, the
# MAGIC    targets in `DRUG_CONCEPT_CANDIDATES_JSON` and no scalar concept. (The `dm+d` VTM concepts with the same code
# MAGIC    are deprecated in this vocabulary release and carry no `Maps to`, so they are only used for the UK display.)
# MAGIC 2. **`IQEMO_DRUG_NAME_TERM_MAP_V1`**: the drug name, brand text in brackets removed and normalised exactly as
# MAGIC    `cancer_treatment_term_map` tokens are, is a single token with a mapped term-map row (EXACT_NAME,
# MAGIC    EXACT_SYNONYM or a reviewed OVERRIDE). The term map now carries these tokens (source `IQEMO_DRUG`).
# MAGIC 3. Otherwise `UNMAPPED` (or `COMBINATION_NAME` when the name splits into several tokens), concept NULL.
# MAGIC
# MAGIC `DRUG_SNOMED_CODE` is the `VTMID` when it is a numeric SNOMED id (UK extension ids included), whether or not
# MAGIC the OMOP vocabulary knows it; local codes such as `BH…`/`CT…` stay only in `DRUG_VTMID`.

# COMMAND ----------

SCTID_PATTERN = r"^[0-9]{6,18}$"


def iqemo_drug_coding():
    """DrugID -> SNOMED code and display, normalised token, OMOP drug concept, mapping status and rule id."""
    drug = spark.table(iq("drug")).select(
        F.col("DrugID").alias("_C_DRUG_ID"),
        F.expr("nullif(trim(VTMID), '')").alias("_VTMID"),
        F.col("Name").alias("_NAME"),
    )
    concept = spark.table(OMOP_CONCEPT)
    snomed_product = concept.where(F.col("vocabulary_id") == "SNOMED").select(
        F.col("concept_code").alias("_VTMID"), F.col("concept_id").alias("_SCT_CONCEPT_ID"),
        F.col("concept_name").alias("_SCT_NAME"))
    dmd_vtm = concept.where((F.col("vocabulary_id") == "dm+d") & (F.col("concept_class_id") == "VTM")).select(
        F.col("concept_code").alias("_VTMID"), F.col("concept_name").alias("_DMD_NAME"))
    maps_to = spark.table(OMOP_REL).where((F.col("relationship_id") == "Maps to") & F.col("invalid_reason").isNull()).select(
        F.col("concept_id_1").alias("_SCT_CONCEPT_ID"), F.col("concept_id_2").alias("_STD_ID"))
    standard = concept.where((F.col("standard_concept") == "S") & F.col("invalid_reason").isNull()).select(
        F.col("concept_id").alias("_STD_ID"), F.col("concept_code").alias("_STD_CODE"), F.col("concept_name").alias("_STD_NAME"))

    # Rule 1: every standard target of the VTM's SNOMED product concept, collected per drug.
    vtm_targets = (
        drug.where(F.col("_VTMID").rlike(SCTID_PATTERN))
        .join(snomed_product, "_VTMID").join(maps_to, "_SCT_CONCEPT_ID").join(standard, "_STD_ID")
        .groupBy("_C_DRUG_ID")
        .agg(F.array_sort(F.collect_set(F.struct(F.col("_STD_ID").cast("long").alias("concept_id"),
                                                 F.col("_STD_CODE").alias("concept_code"),
                                                 F.col("_STD_NAME").alias("concept_name")))).alias("_VTM_TARGETS"))
    )

    # Rule 2: the single normalised name token, looked up in the published term map.
    term_map = spark.table(T_TERM_MAP).where(F.col("SOURCE_PRESENT_IND") == 1).select(
        F.col("drug_token").alias("_TOKEN"), F.col("drug_concept_id").alias("_TM_ID"),
        F.col("drug_concept_code").alias("_TM_CODE"), F.col("drug_concept_name").alias("_TM_NAME"),
        F.col("mapping_status").alias("_TM_STATUS"))

    coded = (
        drug.withColumn("_TOKENS", split_drugs(iqemo_drug_name_text(F.col("_NAME"))))
        .withColumn("_TOKEN", F.when(F.size("_TOKENS") == 1, F.col("_TOKENS")[0]))
        .join(vtm_targets, "_C_DRUG_ID", "left")
        .join(term_map, "_TOKEN", "left")
        .join(F.broadcast(dmd_vtm.dropDuplicates(["_VTMID"])), "_VTMID", "left")
        .join(snomed_product.select("_VTMID", "_SCT_NAME").dropDuplicates(["_VTMID"]), "_VTMID", "left")
    )
    one_vtm_target = F.size("_VTM_TARGETS") == 1
    term_mapped = F.col("_TM_ID").isNotNull()
    return coded.select(
        "_C_DRUG_ID",
        F.when(F.col("_VTMID").rlike(SCTID_PATTERN), F.col("_VTMID")).alias("DRUG_SNOMED_CODE"),
        F.when(F.col("_VTMID").rlike(SCTID_PATTERN), F.coalesce("_DMD_NAME", "_SCT_NAME")).alias("DRUG_SNOMED_DISPLAY"),
        F.concat_ws(" + ", "_TOKENS").alias("DRUG_TOKEN"),
        F.when(one_vtm_target, F.col("_VTM_TARGETS")[0]["concept_id"])
         .when(F.col("_VTM_TARGETS").isNull() & term_mapped, F.col("_TM_ID").cast("long")).alias("DRUG_CONCEPT_ID"),
        F.when(one_vtm_target, F.col("_VTM_TARGETS")[0]["concept_code"])
         .when(F.col("_VTM_TARGETS").isNull() & term_mapped, F.col("_TM_CODE")).alias("DRUG_CONCEPT_CODE"),
        F.when(one_vtm_target, F.col("_VTM_TARGETS")[0]["concept_name"])
         .when(F.col("_VTM_TARGETS").isNull() & term_mapped, F.col("_TM_NAME")).alias("DRUG_CONCEPT_NAME"),
        F.when(one_vtm_target, F.lit("VTM_MAPS_TO"))
         .when(F.col("_VTM_TARGETS").isNotNull(), F.lit("MULTI_INGREDIENT"))
         .when(term_mapped, F.concat(F.lit("TERM_MAP_"), F.col("_TM_STATUS")))
         .when(F.size("_TOKENS") > 1, F.lit("COMBINATION_NAME"))
         .otherwise(F.lit("UNMAPPED")).alias("DRUG_MAPPING_STATUS"),
        F.when(F.col("_VTM_TARGETS").isNotNull(), F.lit("IQEMO_VTM_SNOMED_MAPS_TO_V1"))
         .when(term_mapped, F.lit("IQEMO_DRUG_NAME_TERM_MAP_V1")).alias("DRUG_MAPPING_RULE_ID"),
        F.when(F.size("_VTM_TARGETS") > 1, F.to_json("_VTM_TARGETS")).alias("DRUG_CONCEPT_CANDIDATES_JSON"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_cancer_drug_administration

# COMMAND ----------

DRUG_ADMIN_COMMENT = (
    "iQemo SACT drug administration lines: one row per DiaryEntryDrugID, i.e. one drug on one treatment "
    "appointment (diary entry), whatever its status. ADMINISTRATION_STATUS_CODE is iQemo DiaryEntryDrug.Given decoded "
    "through AdministrationStatus (0 not given, 1 administration commenced, 3 partially administered, 4 supplied to "
    "patient, 5 checked, 6 self administered; 7 is not in the lookup; NULL = no outcome recorded yet, including "
    "future and cancelled appointments). Linked to course and cycle through TreatmentCycleDiaryEntry, to the person "
    "through the cancer_pipeline iQemo link, and coded to SNOMED (VTMID) and OMOP (IQEMO_DRUG_CODING_V1). Planned "
    "protocol dose from the cycle template where CYCLE_EVENT_DRUG_ID is set. Bronze: every source row kept, "
    "deleted/cancelled flagged; soft deletes via SOURCE_PRESENT_IND. IQEMO_SACT_V1."
)

SCHEMA_DRUG_ADMIN = StructType([
    _f("ADMINISTRATION_KEY", StringType(), "sha2 over DIARY_ENTRY_DRUG_ID. MERGE key."),
    _f("DIARY_ENTRY_DRUG_ID", IntegerType(), "iQemo DiaryEntryDrugID: native id of the administration line."),
    _f("DIARY_ENTRY_ID", IntegerType(), "iQemo DiaryEntryID: the treatment appointment the line belongs to."),
    _f("CHEMOTHERAPY_COURSE_ID", IntegerType(), "iQemo course of the appointment (TreatmentCycleDiaryEntry); joins map_cancer_treatment.iqemo_chemotherapy_course_id."),
    _f("TREATMENT_CYCLE_ID", IntegerType(), "iQemo per-course cycle sequence; with CHEMOTHERAPY_COURSE_ID joins map_cancer_treatment_cycle."),
    _f("EPISODE_ID", IntegerType(), "iQemo episode (diagnosis episode) of the appointment."),
    _f("CYCLE_DAY", IntegerType(), "Day of the cycle on which the appointment falls."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id (DiaryEntry.PatientID)."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("APPOINTMENT_START_DT_TM", TimestampType(), "Scheduled start of the treatment appointment (DiaryEntry.StartDate); future appointments included."),
    _f("APPOINTMENT_END_DT_TM", TimestampType(), "Scheduled end of the appointment (DiaryEntry.EndDate)."),
    _f("ARRIVED_DT_TM", TimestampType(), "Patient arrival time (DiaryEntry.Arrived)."),
    _f("PATIENT_LEFT_DT_TM", TimestampType(), "Time the patient left (DiaryEntry.PatientLeft)."),
    _f("APPOINTMENT_CANCELLED", BooleanType(), "Appointment cancelled (DiaryEntry.Cancelled)."),
    _f("APPOINTMENT_CANCELLED_DT_TM", TimestampType(), "Appointment cancellation time (DiaryEntry.DateCancelled)."),
    _f("APPOINTMENT_CANCELLATION_REASON_ID", IntegerType(), "Appointment cancellation reason id (DiaryEntry.CancellationReasonID)."),
    _f("APPOINTMENT_CANCELLATION_REASON_DESC", StringType(), "Appointment cancellation reason (CancellationReason.Description)."),
    _f("APPOINTMENT_DELETED", BooleanType(), "Appointment deleted in iQemo (DiaryEntry.Deleted)."),
    _f("TREATMENT_CENTRE_LOCATION_ID", IntegerType(), "iQemo treatment centre location id (lookup not landed)."),
    _f("LOCATION_ID", StringType(), "iQemo location id of the appointment (lookup not landed)."),
    _f("ORGANISATION_ID", StringType(), "iQemo organisation id of the appointment."),
    _f("IQEMO_DRUG_ID", StringType(), "iQemo DrugID (GUID)."),
    _f("DRUG_NAME", StringType(), "iQemo drug name, verbatim (may include a brand in brackets)."),
    _f("DRUG_VTMID", StringType(), "iQemo VTMID, verbatim: dm+d virtual therapeutic moiety, or a local code (BH…, CT…) for trial and local drugs."),
    _f("DRUG_VPID", StringType(), "iQemo VPID on the drug record (dm+d virtual product), verbatim."),
    _f("DRUG_APID", StringType(), "iQemo APID on the drug record (dm+d actual product), verbatim."),
    _f("DRUG_BNF_CODE", StringType(), "BNF code on the iQemo drug record."),
    _f("DRUG_CATEGORY_ID", IntegerType(), "iQemo drug category id."),
    _f("DRUG_CATEGORY_DESC", StringType(), "iQemo drug category name (DrugCategory.Name)."),
    _f("DRUG_CLINICAL_TRIAL", BooleanType(), "iQemo flag: the drug record is a clinical-trial drug."),
    _f("DRUG_SNOMED_CODE", StringType(), "SNOMED CT id of the drug: the VTMID when it is a numeric SNOMED id (UK extension included); NULL for local codes."),
    _f("DRUG_SNOMED_DISPLAY", StringType(), "UK name of DRUG_SNOMED_CODE (dm+d VTM name, else SNOMED concept name)."),
    _f("DRUG_TOKEN", StringType(), "Drug name normalised as cancer_treatment_term_map tokens are; several tokens joined by ' + '."),
    _f("DRUG_CONCEPT_ID", LongType(), "OMOP standard drug concept (IQEMO_DRUG_CODING_V1); NULL when unmapped, combination or multi-ingredient."),
    _f("DRUG_CONCEPT_CODE", StringType(), "Concept code of DRUG_CONCEPT_ID."),
    _f("DRUG_CONCEPT_NAME", StringType(), "Concept name of DRUG_CONCEPT_ID."),
    _f("DRUG_MAPPING_STATUS", StringType(), "VTM_MAPS_TO / MULTI_INGREDIENT / TERM_MAP_EXACT_NAME / TERM_MAP_EXACT_SYNONYM / TERM_MAP_OVERRIDE / COMBINATION_NAME / UNMAPPED."),
    _f("DRUG_MAPPING_RULE_ID", StringType(), "IQEMO_VTM_SNOMED_MAPS_TO_V1 or IQEMO_DRUG_NAME_TERM_MAP_V1; NULL when unmapped."),
    _f("DRUG_CONCEPT_CANDIDATES_JSON", StringType(), "MULTI_INGREDIENT only: JSON list of the standard concepts the VTM maps to."),
    _f("ADMINISTRATION_STATUS_CODE", IntegerType(), "iQemo DiaryEntryDrug.Given: administration outcome code (see table comment)."),
    _f("ADMINISTRATION_STATUS_DESC", StringType(), "AdministrationStatus.Description of ADMINISTRATION_STATUS_CODE; NULL for code 7 (not in the lookup) and for no outcome."),
    _f("GIVEN_DT_TM", TimestampType(), "Time the outcome was recorded (GivenTimeStamp)."),
    _f("START_DT_TM", TimestampType(), "Administration start time (StartTime)."),
    _f("END_DT_TM", TimestampType(), "Administration end time (EndTime); rarely recorded."),
    _f("CHECKED_DT_TM", TimestampType(), "Pre-administration check time (CheckedTimeStamp)."),
    _f("DISPENSED_DT_TM", TimestampType(), "Pharmacy dispensing time (DispensedDate)."),
    _f("DATE_REQUIRED_DT_TM", TimestampType(), "Date the drug is required (DateRequired)."),
    _f("RELEASE_DT_TM", TimestampType(), "Pharmacy release time (ReleaseDateTime)."),
    _f("GO_AHEAD_GIVEN_DT_TM", TimestampType(), "Time the go-ahead to treat was given (GoAheadGivenDate)."),
    _f("GIVEN_BY_USER_ID", IntegerType(), "iQemo user who recorded the outcome (GivenUserID; user table not landed)."),
    _f("GIVEN_SECOND_USER_ID", IntegerType(), "Second iQemo user on the outcome (GivenSecondUserID)."),
    _f("CHECKED_BY_USER_ID", IntegerType(), "iQemo user who checked before administration (CheckedUserID)."),
    _f("PRESCRIBED_BY_USER_ID", IntegerType(), "iQemo user who prescribed the line (PrescribedByUserID)."),
    _f("DRUG_ORDER", IntegerType(), "Order of the drug on the appointment."),
    _f("DRUG_GROUP", IntegerType(), "iQemo drug group number on the appointment."),
    _f("TREATMENT_STAGE", IntegerType(), "iQemo treatment stage code of the line."),
    _f("PRE_CHEMO", BooleanType(), "iQemo flag: pre-chemotherapy drug."),
    _f("TAKE_OUT_DAY", IntegerType(), "Take-out (to take home) day number."),
    _f("TIME_OF_DAY", StringType(), "Time of day the drug is scheduled."),
    _f("ROUTE_ID", IntegerType(), "iQemo route id."),
    _f("ROUTE_DESC", StringType(), "iQemo route name."),
    _f("ROUTE_SNOMED_CODE", StringType(), "SNOMED CT route of administration: the code on the iQemo route record when it has one (none did at the landing), else the IQEMO_SNOMED_MAP_V1 mapping of the route (3_lookup.omop.iqemo_route_snomed_map)."),
    _f("ROUTE_NATIONAL_CODE", StringType(), "National (dm+d) route code on the iQemo route record."),
    _f("ROUTE_SNOMED_DISPLAY", StringType(), "UK preferred term of ROUTE_SNOMED_CODE when it comes from the mapping."),
    _f("ROUTE_MAP_METHOD", StringType(), "source_native (the iQemo record's own code) or embedding_llm_verified (the mapping: text-embedding-3-large candidates, Opus 5.5 verified)."),
    _f("ROUTE_MAP_RULE_ID", StringType(), "Mapping rule id, e.g. iqemo_snomed_map_v1:iqemo:llm_verified:text-embedding-3-large."),
    _f("ROUTE_MAP_VERSION", StringType(), "Verifier, model and prompt version of the mapping, with its policy hierarchy token."),
    _f("ROUTE_MAP_COSINE", DoubleType(), "text-embedding-3-large cosine between the route name and the chosen concept's nearest term."),
    _f("DRUG_FORM_ID", IntegerType(), "iQemo drug form id."),
    _f("DRUG_FORM_DESC", StringType(), "iQemo drug form description."),
    _f("VEHICLE_ID", IntegerType(), "iQemo vehicle (diluent) id; the landed Vehicle table carries no description."),
    _f("FREQUENCY_CODE_ID", IntegerType(), "iQemo frequency id."),
    _f("FREQUENCY_CODE", StringType(), "iQemo frequency code (FrequencyCode.Code)."),
    _f("MINIMUM_DURATION", IntegerType(), "Minimum administration duration, in DURATION_UNIT."),
    _f("MAXIMUM_DURATION", IntegerType(), "Maximum administration duration, in DURATION_UNIT."),
    _f("DURATION_UNIT_ID", IntegerType(), "iQemo duration unit id."),
    _f("DURATION_UNIT_DESC", StringType(), "iQemo duration unit description."),
    _f("DURATION_HOURS", IntegerType(), "Scheduled administration hours (Hours)."),
    _f("DURATION_MINUTES", IntegerType(), "Scheduled administration minutes (Minutes)."),
    _f("CALCULATION_ID", IntegerType(), "iQemo dose calculation id."),
    _f("CALCULATION_DESC", StringType(), "iQemo dose calculation name (e.g. per m2, per kg, flat)."),
    _f("QUANTITY", IntegerType(), "Quantity on the line."),
    _f("PRESCRIBED_DOSE", DoubleType(), "Current prescribed dose (CurrentPrescribedDose), in DOSE_UNIT_PRESCRIBED."),
    _f("CALCULATED_DOSE", DoubleType(), "Current calculated dose (CurrentCalculatedDose), in DOSE_UNIT_CALCULATED."),
    _f("DOSE_UNIT_ID", IntegerType(), "iQemo dose unit id of the current dose."),
    _f("DOSE_UNIT_PRESCRIBED", StringType(), "Prescribed dose unit (e.g. mg/m2)."),
    _f("DOSE_UNIT_CALCULATED", StringType(), "Calculated dose unit (e.g. mg)."),
    _f("DOSE_UNIT_NATIONAL_CODE", StringType(), "National (dm+d) unit code of the dose unit."),
    _f("REGIMEN_DOSE_CAP", DoubleType(), "Regimen dose cap on the line."),
    _f("HAS_DOSE_HISTORY", BooleanType(), "iQemo flag: the dose changed; versions in map_cancer_drug_dose_change."),
    _f("DOSE_UPDATE_SKIPPED", BooleanType(), "iQemo flag: a dose update was skipped."),
    _f("AMOUNT_GIVEN", DoubleType(), "Amount given (AmountGiven); rarely recorded."),
    _f("ML_GIVEN", DoubleType(), "Volume given in ml (MlsGiven)."),
    _f("TOTAL_VOLUME", DoubleType(), "Total volume of the prepared product."),
    _f("INFUSION_RATE", DoubleType(), "Infusion rate."),
    _f("QUANTITY_DISPENSED", IntegerType(), "Quantity dispensed."),
    _f("NOT_DISPENSED", BooleanType(), "iQemo flag: not dispensed."),
    _f("NOT_GIVEN_REASON_ID", IntegerType(), "Reason the drug was not given (DrugNotGivenReasonID)."),
    _f("NOT_GIVEN_REASON_DESC", StringType(), "DrugNotGivenReason.Description."),
    _f("PARTIAL_ADMIN_REASON_ID", IntegerType(), "Reason for partial administration (DrugPartialAdminReasonID); its values do not match the landed IncompleteAdminReason lookup, so no description."),
    _f("REMOVAL_REASON_ID", IntegerType(), "Reason the drug was removed from the appointment (DrugRemovalReasonID)."),
    _f("REMOVAL_REASON_DESC", StringType(), "DrugRemovalReason.Description."),
    _f("REMOVAL_DT_TM", TimestampType(), "Time the drug was removed (DrugRemovalTimestamp)."),
    _f("HOLD_REASON_ID", IntegerType(), "Reason the drug was put on hold (HoldItemReasonID)."),
    _f("HOLD_REASON_DESC", StringType(), "HoldItemReason.Description."),
    _f("ON_HOLD_REASON_TEXT", StringType(), "Free-text on-hold reason (OnHoldReason)."),
    _f("BATCH_NUMBER", StringType(), "Product batch number."),
    _f("EXPIRY_DATE", StringType(), "Product expiry date as recorded (free text in source)."),
    _f("DILUENT_BATCH_NUMBER", StringType(), "Diluent batch number."),
    _f("DILUENT_EXPIRY_DATE", StringType(), "Diluent expiry date as recorded."),
    _f("COMMENTS", StringType(), "Free-text comments on the line."),
    _f("ADMINISTRATION_COMMENT", StringType(), "Free-text administration comment."),
    _f("SPECIAL_INSTRUCTIONS", StringType(), "Free-text special instructions."),
    _f("CANCELLED", BooleanType(), "Drug line cancelled (DiaryEntryDrug.Cancelled)."),
    _f("DELETED", BooleanType(), "Drug line deleted in iQemo (DiaryEntryDrug.Deleted)."),
    _f("DATE_DELETED", DateType(), "Date the drug line was deleted."),
    _f("ACTIVE_IND", IntegerType(), "0 when the drug line or its appointment is deleted in iQemo, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("DISPENSED_PRODUCT_COUNT", IntegerType(), "Number of dm+d virtual products prescribed for the line (PrescribedDrugVirtualDrugProduct)."),
    _f("DISPENSED_VPID", StringType(), "dm+d VPID of the prescribed product when exactly one distinct product is recorded."),
    _f("DISPENSED_PRODUCTS_JSON", StringType(), "JSON list of every prescribed product: id, VPID, product name, tablet size, quantity."),
    _f("CYCLE_EVENT_DRUG_ID", StringType(), "iQemo cycle-template drug the line was generated from (CycleEventDrugID)."),
    _f("PROTOCOL_CYCLE_DAY", IntegerType(), "Cycle day of the template event (CycleEvent.CycleDay)."),
    _f("PROTOCOL_DOSE_VALUE", DoubleType(), "Protocol dose of the template drug (CycleEventDrugDose -> Dose.DoseValue)."),
    _f("PROTOCOL_DOSE_UNIT_ID", IntegerType(), "Dose unit id of the protocol dose."),
    _f("PROTOCOL_DOSE_UNIT_PRESCRIBED", StringType(), "Prescribed unit of the protocol dose."),
    _f("PROTOCOL_DOSE_CAP", DoubleType(), "Dose cap on the template drug."),
    _f("PROTOCOL_TRIAL_DRUG", BooleanType(), "iQemo flag on the template drug: trial drug."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "DiaryEntryDrug.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "DiaryEntryDrug.DateUpdated."),
    _f("SRC_ADC_UPDT", TimestampType(), "Load time of the DiaryEntryDrug source row (separate from processing time)."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def dispensed_products():
    """Per DiaryEntryDrugID: count, single distinct VPID, and the JSON list of prescribed dm+d virtual products."""
    pdvp = spark.table(iq("prescribed_drug_virtual_drug_product"))
    vdp = spark.table(iq("virtual_drug_product")).select(
        "VirtualDrugProductID", F.col("VPID").cast("string").alias("_VPID"), F.col("ProductName").alias("_PRODUCT_NAME"))
    products = pdvp.join(vdp, "VirtualDrugProductID", "left")
    return products.groupBy(F.col("DiaryEntryDrugID").alias("_P_DED_ID")).agg(
        F.count("*").cast("int").alias("DISPENSED_PRODUCT_COUNT"),
        F.when(F.countDistinct("_VPID") == 1, F.first("_VPID", ignorenulls=True)).alias("DISPENSED_VPID"),
        F.to_json(F.array_sort(F.collect_list(F.struct(
            F.col("PrescribedDrugVirtualDrugProductID").alias("id"), F.col("_VPID").alias("vpid"),
            F.col("_PRODUCT_NAME").alias("product_name"), F.col("TabletSize").alias("tablet_size"),
            F.col("Quantity").alias("quantity"))))).alias("DISPENSED_PRODUCTS_JSON"),
    )


def protocol_doses():
    """Per CycleEventDrugID: the cycle-template day, protocol dose, unit, dose cap and trial flag."""
    ced = spark.table(iq("cycle_event_drug")).select(
        F.col("CycleEventDrugID").alias("_PR_CED_ID"), "CycleEventID",
        F.col("DoseCap").alias("PROTOCOL_DOSE_CAP"), F.col("TrialDrug").alias("PROTOCOL_TRIAL_DRUG"))
    event = spark.table(iq("cycle_event")).select("CycleEventID", F.col("CycleDay").alias("PROTOCOL_CYCLE_DAY"))
    dose = (
        spark.table(iq("cycle_event_drug_dose")).select(F.col("CycleEventDrugID").alias("_PR_CED_ID"), "DoseID")
        .join(spark.table(iq("dose")).select("DoseID", F.col("DoseValue").alias("PROTOCOL_DOSE_VALUE"),
                                             F.col("DoseUnitID").alias("PROTOCOL_DOSE_UNIT_ID")), "DoseID", "left")
        .drop("DoseID")
    )
    unit = lookup("dose_unit", "_PU").select(F.col("_LK__PU_ID").alias("_PU_ID"), F.col("_PU_UNIT_PRESCRIBED").alias("PROTOCOL_DOSE_UNIT_PRESCRIBED"))
    return (
        ced.join(event, "CycleEventID", "left").drop("CycleEventID")
        .join(dose, "_PR_CED_ID", "left")
        .join(unit, F.col("PROTOCOL_DOSE_UNIT_ID") == F.col("_PU_ID"), "left").drop("_PU_ID")
    )


def build_drug_administration():
    """One row per iQemo DiaryEntryDrugID with appointment, course/cycle, person, drug coding, status and doses."""
    ded = spark.table(iq("diary_entry_drug")).alias("d")
    de = spark.table(iq("diary_entry")).select(
        F.col("DiaryEntryID").alias("_DE_ID"),
        F.col("PatientID").cast("int").alias("IQEMO_PATIENT_ID"),
        F.col("StartDate").alias("APPOINTMENT_START_DT_TM"), F.col("EndDate").alias("APPOINTMENT_END_DT_TM"),
        F.col("Arrived").alias("ARRIVED_DT_TM"), F.col("PatientLeft").alias("PATIENT_LEFT_DT_TM"),
        F.col("Cancelled").alias("APPOINTMENT_CANCELLED"), F.col("DateCancelled").alias("APPOINTMENT_CANCELLED_DT_TM"),
        F.col("CancellationReasonID").cast("int").alias("APPOINTMENT_CANCELLATION_REASON_ID"),
        F.col("Deleted").alias("APPOINTMENT_DELETED"),
        F.col("TreatmentCentreLocationID").cast("int").alias("TREATMENT_CENTRE_LOCATION_ID"),
        F.col("LocationID").alias("LOCATION_ID"), F.col("OrganisationID").alias("ORGANISATION_ID"),
    )
    tcde = spark.table(iq("treatment_cycle_diary_entry")).select(
        F.col("DiaryEntryID").alias("_TC_DE_ID"),
        F.col("ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"),
        F.col("EpisodeID").cast("int").alias("EPISODE_ID"), F.col("CycleDay").cast("int").alias("CYCLE_DAY"),
    )
    drug = spark.table(iq("drug")).select(
        F.col("DrugID").alias("_DRUG_ID"), F.col("Name").alias("DRUG_NAME"), F.col("VTMID").alias("DRUG_VTMID"),
        F.col("VPID").alias("DRUG_VPID"), F.col("APID").alias("DRUG_APID"), F.col("BNFCode").alias("DRUG_BNF_CODE"),
        F.col("DrugCategoryID").cast("int").alias("DRUG_CATEGORY_ID"), F.col("ClinicalTrial").alias("DRUG_CLINICAL_TRIAL"),
    )

    base = (
        ded
        .join(de, F.col("d.DiaryEntryID") == F.col("_DE_ID"), "left")
        .join(tcde, F.col("d.DiaryEntryID") == F.col("_TC_DE_ID"), "left")
        .join(drug, F.col("d.DrugID") == F.col("_DRUG_ID"), "left")
        .join(iqemo_drug_coding(), F.col("d.DrugID") == F.col("_C_DRUG_ID"), "left")
        .join(dispensed_products(), F.col("d.DiaryEntryDrugID") == F.col("_P_DED_ID"), "left")
        .join(protocol_doses(), F.col("d.CycleEventDrugID") == F.col("_PR_CED_ID"), "left")
    )
    base = with_lookup(base, "cancellation_reason", "APPOINTMENT_CANCELLATION_REASON", F.col("APPOINTMENT_CANCELLATION_REASON_ID"))
    base = with_lookup(base, "drug_category", "DRUG_CATEGORY", F.col("DRUG_CATEGORY_ID"))
    base = with_lookup(base, "administration_status", "ADMINISTRATION_STATUS", F.col("d.Given"))
    base = with_lookup(base, "route", "ROUTE", F.col("d.RouteID"))
    base = base.join(route_snomed_map(), F.col("d.RouteID").cast("int") == F.col("_RM_ROUTE_ID"), "left")
    base = with_lookup(base, "drug_form", "DRUG_FORM", F.col("d.DrugFormID"))
    base = with_lookup(base, "frequency_code", "FREQUENCY", F.col("d.FrequencyCodeID"))
    base = with_lookup(base, "duration_unit", "DURATION_UNIT", F.col("d.DurationUnitID"))
    base = with_lookup(base, "calculation", "CALCULATION", F.col("d.CalculationID"))
    base = with_lookup(base, "dose_unit", "DOSE_UNIT", F.col("d.CurrentDoseUnitID"))
    base = with_lookup(base, "drug_not_given_reason", "NOT_GIVEN_REASON", F.col("d.DrugNotGivenReasonID"))
    base = with_lookup(base, "drug_removal_reason", "REMOVAL_REASON", F.col("d.DrugRemovalReasonID"))
    base = with_lookup(base, "hold_item_reason", "HOLD_REASON", F.col("d.HoldItemReasonID"))
    base = with_patient_link(base, "IQEMO_PATIENT_ID")

    d = lambda name: F.col(f"d.{name}")  # noqa: E731  (source column of DiaryEntryDrug)
    return base.select(
        d("DiaryEntryDrugID").cast("int").alias("DIARY_ENTRY_DRUG_ID"),
        d("DiaryEntryID").cast("int").alias("DIARY_ENTRY_ID"),
        "CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID", "EPISODE_ID", "CYCLE_DAY",
        "IQEMO_PATIENT_ID", "PERSON_ID", "link_status", "NHS_Number", "MRN",
        "APPOINTMENT_START_DT_TM", "APPOINTMENT_END_DT_TM", "ARRIVED_DT_TM", "PATIENT_LEFT_DT_TM",
        "APPOINTMENT_CANCELLED", "APPOINTMENT_CANCELLED_DT_TM", "APPOINTMENT_CANCELLATION_REASON_ID",
        "APPOINTMENT_CANCELLATION_REASON_DESC", "APPOINTMENT_DELETED",
        "TREATMENT_CENTRE_LOCATION_ID", "LOCATION_ID", "ORGANISATION_ID",
        d("DrugID").alias("IQEMO_DRUG_ID"), "DRUG_NAME", "DRUG_VTMID", "DRUG_VPID", "DRUG_APID", "DRUG_BNF_CODE",
        "DRUG_CATEGORY_ID", "DRUG_CATEGORY_DESC", "DRUG_CLINICAL_TRIAL",
        "DRUG_SNOMED_CODE", "DRUG_SNOMED_DISPLAY", "DRUG_TOKEN", "DRUG_CONCEPT_ID", "DRUG_CONCEPT_CODE",
        "DRUG_CONCEPT_NAME", "DRUG_MAPPING_STATUS", "DRUG_MAPPING_RULE_ID", "DRUG_CONCEPT_CANDIDATES_JSON",
        d("Given").cast("int").alias("ADMINISTRATION_STATUS_CODE"), "ADMINISTRATION_STATUS_DESC",
        d("GivenTimeStamp").alias("GIVEN_DT_TM"), d("StartTime").alias("START_DT_TM"), d("EndTime").alias("END_DT_TM"),
        d("CheckedTimeStamp").alias("CHECKED_DT_TM"), d("DispensedDate").alias("DISPENSED_DT_TM"),
        d("DateRequired").alias("DATE_REQUIRED_DT_TM"), d("ReleaseDateTime").alias("RELEASE_DT_TM"),
        d("GoAheadGivenDate").alias("GO_AHEAD_GIVEN_DT_TM"),
        d("GivenUserID").cast("int").alias("GIVEN_BY_USER_ID"), d("GivenSecondUserID").cast("int").alias("GIVEN_SECOND_USER_ID"),
        d("CheckedUserID").cast("int").alias("CHECKED_BY_USER_ID"), d("PrescribedByUserID").cast("int").alias("PRESCRIBED_BY_USER_ID"),
        d("DrugOrder").cast("int").alias("DRUG_ORDER"), d("DrugGroup").cast("int").alias("DRUG_GROUP"),
        d("TreatmentStage").cast("int").alias("TREATMENT_STAGE"), d("PreChemo").alias("PRE_CHEMO"),
        d("TakeOutDay").cast("int").alias("TAKE_OUT_DAY"), d("TimeOfDay").alias("TIME_OF_DAY"),
        d("RouteID").cast("int").alias("ROUTE_ID"), "ROUTE_DESC",
        F.coalesce(F.col("ROUTE_SNOMEDCT_CODE"), F.col("_RM_SNOMED_CODE")).alias("ROUTE_SNOMED_CODE"),
        "ROUTE_NATIONAL_CODE",
        F.when(F.col("ROUTE_SNOMEDCT_CODE").isNull(), F.col("_RM_SNOMED_DISPLAY")).alias("ROUTE_SNOMED_DISPLAY"),
        F.when(F.col("ROUTE_SNOMEDCT_CODE").isNotNull(), F.lit("source_native"))
         .otherwise(F.col("_RM_METHOD")).alias("ROUTE_MAP_METHOD"),
        F.when(F.col("ROUTE_SNOMEDCT_CODE").isNull(), F.col("_RM_RULE_ID")).alias("ROUTE_MAP_RULE_ID"),
        F.when(F.col("ROUTE_SNOMEDCT_CODE").isNull(), F.col("_RM_VERSION")).alias("ROUTE_MAP_VERSION"),
        F.when(F.col("ROUTE_SNOMEDCT_CODE").isNull(), F.col("_RM_COSINE")).alias("ROUTE_MAP_COSINE"),
        d("DrugFormID").cast("int").alias("DRUG_FORM_ID"), "DRUG_FORM_DESC", d("VehicleID").cast("int").alias("VEHICLE_ID"),
        d("FrequencyCodeID").cast("int").alias("FREQUENCY_CODE_ID"), F.col("FREQUENCY_CODE").alias("FREQUENCY_CODE"),
        d("MinimumDuration").cast("int").alias("MINIMUM_DURATION"), d("MaximumDuration").cast("int").alias("MAXIMUM_DURATION"),
        d("DurationUnitID").cast("int").alias("DURATION_UNIT_ID"), "DURATION_UNIT_DESC",
        d("Hours").cast("int").alias("DURATION_HOURS"), d("Minutes").cast("int").alias("DURATION_MINUTES"),
        d("CalculationID").cast("int").alias("CALCULATION_ID"), "CALCULATION_DESC",
        d("Quantity").cast("int").alias("QUANTITY"),
        d("CurrentPrescribedDose").alias("PRESCRIBED_DOSE"), d("CurrentCalculatedDose").alias("CALCULATED_DOSE"),
        d("CurrentDoseUnitID").cast("int").alias("DOSE_UNIT_ID"),
        F.col("DOSE_UNIT_UNIT_PRESCRIBED").alias("DOSE_UNIT_PRESCRIBED"),
        F.col("DOSE_UNIT_UNIT_CALCULATED").alias("DOSE_UNIT_CALCULATED"),
        "DOSE_UNIT_NATIONAL_CODE",
        d("RegimenDoseCap").alias("REGIMEN_DOSE_CAP"), d("HasDoseHistory").alias("HAS_DOSE_HISTORY"),
        d("DoseUpdateSkipped").alias("DOSE_UPDATE_SKIPPED"),
        d("AmountGiven").alias("AMOUNT_GIVEN"), d("MlsGiven").alias("ML_GIVEN"), d("TotalVolume").alias("TOTAL_VOLUME"),
        d("InfusionRate").alias("INFUSION_RATE"), d("QuantityDispensed").cast("int").alias("QUANTITY_DISPENSED"),
        d("NotDispensed").alias("NOT_DISPENSED"),
        d("DrugNotGivenReasonID").cast("int").alias("NOT_GIVEN_REASON_ID"), "NOT_GIVEN_REASON_DESC",
        d("DrugPartialAdminReasonID").cast("int").alias("PARTIAL_ADMIN_REASON_ID"),
        d("DrugRemovalReasonID").cast("int").alias("REMOVAL_REASON_ID"), "REMOVAL_REASON_DESC",
        d("DrugRemovalTimestamp").alias("REMOVAL_DT_TM"),
        d("HoldItemReasonID").cast("int").alias("HOLD_REASON_ID"), "HOLD_REASON_DESC",
        d("OnHoldReason").alias("ON_HOLD_REASON_TEXT"),
        d("BatchNumber").alias("BATCH_NUMBER"), d("ExpiryDate").alias("EXPIRY_DATE"),
        d("DiluentBatchNumber").alias("DILUENT_BATCH_NUMBER"), d("DiluentExpiryDate").alias("DILUENT_EXPIRY_DATE"),
        d("Comments").alias("COMMENTS"), d("AdministrationComment").alias("ADMINISTRATION_COMMENT"),
        d("SpecialInstructions").alias("SPECIAL_INSTRUCTIONS"),
        d("Cancelled").alias("CANCELLED"), d("Deleted").alias("DELETED"), d("DateDeleted").alias("DATE_DELETED"),
        F.when(F.coalesce(d("Deleted"), F.lit(False)) | F.coalesce(F.col("APPOINTMENT_DELETED"), F.lit(False)), F.lit(0))
         .otherwise(F.lit(1)).alias("ACTIVE_IND"),
        "DISPENSED_PRODUCT_COUNT", "DISPENSED_VPID", "DISPENSED_PRODUCTS_JSON",
        d("CycleEventDrugID").alias("CYCLE_EVENT_DRUG_ID"), "PROTOCOL_CYCLE_DAY", "PROTOCOL_DOSE_VALUE",
        F.col("PROTOCOL_DOSE_UNIT_ID").cast("int").alias("PROTOCOL_DOSE_UNIT_ID"), "PROTOCOL_DOSE_UNIT_PRESCRIBED",
        "PROTOCOL_DOSE_CAP", "PROTOCOL_TRIAL_DRUG",
        d("DateCreated").alias("SOURCE_DATE_CREATED"), d("DateUpdated").alias("SOURCE_DATE_UPDATED"),
        d("ADC_UPDT").alias("SRC_ADC_UPDT"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_cancer_drug_dose_change

# COMMAND ----------

DOSE_CHANGE_COMMENT = (
    "iQemo dose versions of SACT drug administrations: one row per DiaryEntryDrugDoseID. Every recorded dose of a "
    "DiaryEntryDrug line, with change reason and date; CURRENT_DOSE marks the version in force (iQemo flips it in "
    "place without a DateUpdated, so the source is loaded as a full weekly snapshot). Links to the toxicity grade, "
    "pathology result and measurement that drove a change are carried as iQemo ids. Joins "
    "map_cancer_drug_administration on DIARY_ENTRY_DRUG_ID. Every source row kept; soft deletes via "
    "SOURCE_PRESENT_IND. IQEMO_SACT_V1."
)

SCHEMA_DOSE_CHANGE = StructType([
    _f("DOSE_CHANGE_KEY", StringType(), "sha2 over DIARY_ENTRY_DRUG_DOSE_ID. MERGE key."),
    _f("DIARY_ENTRY_DRUG_DOSE_ID", IntegerType(), "iQemo DiaryEntryDrugDoseID: native id of the dose version."),
    _f("DIARY_ENTRY_DRUG_ID", IntegerType(), "Administration line the dose belongs to; joins map_cancer_drug_administration."),
    _f("DIARY_ENTRY_ID", IntegerType(), "Treatment appointment of the administration."),
    _f("CHEMOTHERAPY_COURSE_ID", IntegerType(), "iQemo course of the appointment (TreatmentCycleDiaryEntry)."),
    _f("TREATMENT_CYCLE_ID", IntegerType(), "iQemo per-course cycle sequence of the appointment."),
    _f("IQEMO_PATIENT_ID", IntegerType(), "iQemo native patient id of the appointment."),
    _f("PERSON_ID", LongType(), "Millennium person via the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting (row kept)."),
    _f("link_status", StringType(), "LINKED_BOTH / LINKED_MRN / LINKED_NHS / CONFLICT / AMBIGUOUS / UNLINKED."),
    _f("NHS_Number", StringType(), "NHS number of the iQemo patient (kept even when unlinked)."),
    _f("MRN", StringType(), "Hospital number of the iQemo patient (kept even when unlinked)."),
    _f("IQEMO_DRUG_ID", StringType(), "iQemo DrugID of the dose version."),
    _f("PRESCRIBED_DOSE", DoubleType(), "Prescribed dose of this version, in DOSE_UNIT_PRESCRIBED."),
    _f("CALCULATED_DOSE", DoubleType(), "Calculated dose of this version, in DOSE_UNIT_CALCULATED."),
    _f("DOSE_UNIT_ID", IntegerType(), "iQemo dose unit id."),
    _f("DOSE_UNIT_PRESCRIBED", StringType(), "Prescribed dose unit."),
    _f("DOSE_UNIT_CALCULATED", StringType(), "Calculated dose unit."),
    _f("FINAL_ML", DoubleType(), "Final volume in ml (FinalMls)."),
    _f("CURRENT_DOSE", BooleanType(), "iQemo flag: this is the dose in force for the administration."),
    _f("DATE_CHANGED", TimestampType(), "Time the dose was set or changed."),
    _f("DOSE_CHANGE_REASON_ID", IntegerType(), "iQemo dose change reason id."),
    _f("DOSE_CHANGE_REASON_DESC", StringType(), "DoseChangeReason.Description."),
    _f("MANUAL_CHANGE", BooleanType(), "iQemo flag: changed by hand rather than by a rule."),
    _f("VERBAL_CONSENT_RECEIVED", BooleanType(), "iQemo flag: verbal consent recorded for the change."),
    _f("DOSE_MESSAGE", StringType(), "Free-text dose message."),
    _f("DOSE_HISTORY", StringType(), "Free-text dose history recorded by iQemo."),
    _f("CHANGED_BY_USER_ID", IntegerType(), "iQemo user who set the dose (UserID; user table not landed)."),
    _f("ASSESSMENT_ITEM_ID", IntegerType(), "iQemo assessment (toxicity) item behind the change."),
    _f("ASSESSMENT_ITEM_GRADE", IntegerType(), "Grade of that item behind the change."),
    _f("PATIENT_ASSESSMENT_ITEM_SCORE_ID", IntegerType(), "iQemo patient assessment item score behind the change."),
    _f("PATHOLOGY_RESULT_ID", IntegerType(), "iQemo pathology result id behind the change (PathologyResult is not landed)."),
    _f("PATHOLOGY_TEST_RESULT", DoubleType(), "Pathology test value behind the change."),
    _f("PATIENT_MEASUREMENT_ID", IntegerType(), "iQemo patient measurement (height/weight/BSA) behind the dose."),
    _f("CYCLE_ACTION_ID", IntegerType(), "iQemo cycle action rule id behind the change."),
    _f("DELETED", BooleanType(), "Dose version deleted in iQemo."),
    _f("DATE_DELETED", DateType(), "Date the dose version was deleted."),
    _f("ACTIVE_IND", IntegerType(), "0 when the dose version is deleted in iQemo, else 1. Silver's ACTIVE_ROWS_V1 rule keeps only ACTIVE_IND <> 0; bronze keeps every row."),
    _f("SOURCE_DATE_CREATED", TimestampType(), "DiaryEntryDrugDose.DateCreated."),
    _f("SOURCE_DATE_UPDATED", TimestampType(), "DiaryEntryDrugDose.DateUpdated (never filled at the 2026-11-26 landing)."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def build_dose_change():
    """One row per iQemo DiaryEntryDrugDoseID with its course/cycle, person and decoded unit and reason."""
    dose = spark.table(iq("diary_entry_drug_dose")).alias("x")
    de = spark.table(iq("diary_entry")).select(
        F.col("DiaryEntryID").alias("_DE_ID"), F.col("PatientID").cast("int").alias("IQEMO_PATIENT_ID"))
    tcde = spark.table(iq("treatment_cycle_diary_entry")).select(
        F.col("DiaryEntryID").alias("_TC_DE_ID"),
        F.col("ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"))
    base = (
        dose.join(de, F.col("x.DiaryEntryID") == F.col("_DE_ID"), "left")
        .join(tcde, F.col("x.DiaryEntryID") == F.col("_TC_DE_ID"), "left")
    )
    base = with_lookup(base, "dose_unit", "DOSE_UNIT", F.col("x.DoseUnitID"))
    base = with_lookup(base, "dose_change_reason", "DOSE_CHANGE_REASON", F.col("x.DoseChangeReasonID"))
    base = with_patient_link(base, "IQEMO_PATIENT_ID")
    x = lambda name: F.col(f"x.{name}")  # noqa: E731  (source column of DiaryEntryDrugDose)
    return base.select(
        x("DiaryEntryDrugDoseID").cast("int").alias("DIARY_ENTRY_DRUG_DOSE_ID"),
        x("DiaryEntryDrugID").cast("int").alias("DIARY_ENTRY_DRUG_ID"),
        x("DiaryEntryID").cast("int").alias("DIARY_ENTRY_ID"),
        "CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID", "IQEMO_PATIENT_ID", "PERSON_ID", "link_status", "NHS_Number", "MRN",
        x("DrugID").alias("IQEMO_DRUG_ID"),
        x("PrescribedDose").alias("PRESCRIBED_DOSE"), x("CalculatedDose").alias("CALCULATED_DOSE"),
        x("DoseUnitID").cast("int").alias("DOSE_UNIT_ID"),
        F.col("DOSE_UNIT_UNIT_PRESCRIBED").alias("DOSE_UNIT_PRESCRIBED"),
        F.col("DOSE_UNIT_UNIT_CALCULATED").alias("DOSE_UNIT_CALCULATED"),
        x("FinalMls").alias("FINAL_ML"), x("CurrentDose").alias("CURRENT_DOSE"), x("DateChanged").alias("DATE_CHANGED"),
        x("DoseChangeReasonID").cast("int").alias("DOSE_CHANGE_REASON_ID"), "DOSE_CHANGE_REASON_DESC",
        x("ManualChange").alias("MANUAL_CHANGE"), x("VerbalConsentReceived").alias("VERBAL_CONSENT_RECEIVED"),
        x("DoseMessage").alias("DOSE_MESSAGE"), x("DoseHistory").alias("DOSE_HISTORY"),
        x("UserID").cast("int").alias("CHANGED_BY_USER_ID"),
        x("AssessmentItemID").cast("int").alias("ASSESSMENT_ITEM_ID"),
        x("AssessmentItemGrade").cast("int").alias("ASSESSMENT_ITEM_GRADE"),
        x("PatientAssessmentItemScoreID").cast("int").alias("PATIENT_ASSESSMENT_ITEM_SCORE_ID"),
        x("PathologyResultID").cast("int").alias("PATHOLOGY_RESULT_ID"), x("PathologyTestResult").alias("PATHOLOGY_TEST_RESULT"),
        x("PatientMeasurementID").cast("int").alias("PATIENT_MEASUREMENT_ID"), x("CycleActionID").cast("int").alias("CYCLE_ACTION_ID"),
        x("Deleted").alias("DELETED"), x("DateDeleted").alias("DATE_DELETED"),
        F.when(F.coalesce(x("Deleted"), F.lit(False)), F.lit(0)).otherwise(F.lit(1)).alias("ACTIVE_IND"),
        x("DateCreated").alias("SOURCE_DATE_CREATED"), x("DateUpdated").alias("SOURCE_DATE_UPDATED"),
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## map_cancer_treatment_cycle_detail
# MAGIC
# MAGIC A 1:1 companion of `map_cancer_treatment_cycle` (same key), built here rather than by adding columns to
# MAGIC that table: `parity_closure_pipeline` rebuilds only courses whose cycle/course/map rows moved, with schema
# MAGIC evolution off, so new sources (intent, lookups) would neither reach existing rows nor trigger a rebuild.
# MAGIC The grain is every cycle key in `iqemo_treatment_cycle` or `iqemo_treatment_cycle_treatment_intent`.
# MAGIC About 12% of cycles carry more than one intent: all are kept in `TREATMENT_INTENTS_JSON` (by id) and the
# MAGIC lowest-id one is the scalar `PRIMARY_TREATMENT_INTENT_*`.

# COMMAND ----------

CYCLE_DETAIL_COMMENT = (
    "Treatment intent and decoded cycle codes for iQemo treatment cycles: one row per (CHEMOTHERAPY_COURSE_ID, "
    "TREATMENT_CYCLE_ID), the key of map_cancer_treatment_cycle. Intent from TreatmentCycleTreatmentIntent + "
    "TreatmentIntent (SACT v3 code, palliative flag); all intents kept as JSON, the lowest-id one as scalar. "
    "Performance status, cancellation reason (with its SACT planned-treatment-change code), treatment response, "
    "case type and line of treatment decoded from the landed iQemo lookups. Soft deletes via SOURCE_PRESENT_IND. "
    "IQEMO_SACT_V1."
)

SCHEMA_CYCLE_DETAIL = StructType([
    _f("CYCLE_DETAIL_KEY", StringType(), "sha2 over (CHEMOTHERAPY_COURSE_ID, TREATMENT_CYCLE_ID). MERGE key."),
    _f("CHEMOTHERAPY_COURSE_ID", IntegerType(), "iQemo course id; with TREATMENT_CYCLE_ID joins map_cancer_treatment_cycle."),
    _f("TREATMENT_CYCLE_ID", IntegerType(), "iQemo per-course cycle sequence."),
    _f("CYCLE_IN_TREATMENT_CYCLE", BooleanType(), "True when the key exists in iqemo_treatment_cycle (false = intent row without a cycle)."),
    _f("TREATMENT_INTENT_COUNT", IntegerType(), "Number of intents recorded for the cycle (0 when none)."),
    _f("PRIMARY_TREATMENT_INTENT_ID", IntegerType(), "Lowest-id intent of the cycle (TreatmentIntentID)."),
    _f("PRIMARY_TREATMENT_INTENT_DESC", StringType(), "TreatmentIntent.Description of the primary intent."),
    _f("PRIMARY_TREATMENT_INTENT_SACT3_CODE", StringType(), "SACT v3 intent code of the primary intent (trimmed)."),
    _f("PRIMARY_TREATMENT_INTENT_PALLIATIVE", BooleanType(), "TreatmentIntent.IsPalliativeIntent of the primary intent."),
    _f("TREATMENT_INTENTS_JSON", StringType(), "JSON list of every intent of the cycle, ordered by id: id, intent id, description, SACT v3 code, palliative flag."),
    _f("PERFORMANCE_STATUS_ADULT_ID", IntegerType(), "iQemo adult performance status id on the cycle."),
    _f("PERFORMANCE_STATUS_ADULT_DESC", StringType(), "Adult performance status description (WHO/ECOG wording as held in iQemo)."),
    _f("PERFORMANCE_STATUS_YOUNG_PERSON_ID", IntegerType(), "iQemo young-person performance status id on the cycle."),
    _f("PERFORMANCE_STATUS_YOUNG_PERSON_DESC", StringType(), "Young-person performance status description."),
    _f("CANCELLATION_REASON_ID", IntegerType(), "iQemo cycle cancellation reason id."),
    _f("CANCELLATION_REASON_DESC", StringType(), "Cycle cancellation reason description."),
    _f("CANCELLATION_PLANNED_TREATMENT_CHANGE_CODE", IntegerType(), "SACT planned-treatment-change code of the cancellation reason."),
    _f("TREATMENT_RESPONSE_ID", IntegerType(), "iQemo treatment response id on the cycle."),
    _f("TREATMENT_RESPONSE_DESC", StringType(), "Treatment response description."),
    _f("CASE_TYPE_ID", IntegerType(), "iQemo case type id on the cycle."),
    _f("CASE_TYPE_DESC", StringType(), "Case type description."),
    _f("LINE_OF_TREATMENT_ID", IntegerType(), "iQemo line of treatment id of the course."),
    _f("LINE_OF_TREATMENT_DESC", StringType(), "Line of treatment description."),
    _f("SOURCE_PRESENT_IND", IntegerType(), "1 = present in latest recompute; 0 = soft-deleted."),
    _f("ROW_HASH", StringType(), "sha2 over payload; update-only-when-changed MERGE."),
    _f("ADC_UPDT", TimestampType(), "Pipeline processing timestamp."),
])


def cycle_intents():
    """Per (course, cycle): intent count, the lowest-id intent decoded, and the JSON list of all intents."""
    intent = with_lookup(
        spark.table(iq("treatment_cycle_treatment_intent")), "treatment_intent", "TI", F.col("TreatmentIntentID"))
    entries = intent.select(
        F.col("ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"),
        F.struct(
            F.col("TreatmentCycleTreatmentIntentID").cast("int").alias("id"),
            F.col("TreatmentIntentID").cast("int").alias("intent_id"),
            F.col("TI_DESC").alias("description"),
            F.col("TI_SACT3_CODE").alias("sact3_code"),
            F.col("TI_IS_PALLIATIVE_INTENT").alias("palliative"),
        ).alias("_INTENT"),
    )
    grouped = entries.groupBy("CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID").agg(
        F.array_sort(F.collect_list("_INTENT")).alias("_INTENTS"),   # struct sort = by id first
    )
    first = F.col("_INTENTS")[0]
    return grouped.select(
        "CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID",
        F.size("_INTENTS").cast("int").alias("TREATMENT_INTENT_COUNT"),
        first["intent_id"].alias("PRIMARY_TREATMENT_INTENT_ID"),
        first["description"].alias("PRIMARY_TREATMENT_INTENT_DESC"),
        first["sact3_code"].alias("PRIMARY_TREATMENT_INTENT_SACT3_CODE"),
        first["palliative"].alias("PRIMARY_TREATMENT_INTENT_PALLIATIVE"),
        F.to_json("_INTENTS").alias("TREATMENT_INTENTS_JSON"),
    )


def build_cycle_detail():
    """One row per cycle key in iqemo_treatment_cycle or the intent table, with intents and decoded cycle codes."""
    cycle = spark.table(iq("treatment_cycle")).select(
        F.col("ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("TreatmentCycleID").cast("int").alias("TREATMENT_CYCLE_ID"),
        F.lit(True).alias("CYCLE_IN_TREATMENT_CYCLE"),
        F.col("PerformanceStatusAdultID").cast("int").alias("PERFORMANCE_STATUS_ADULT_ID"),
        F.col("PerformanceStatusYoungPersonID").cast("int").alias("PERFORMANCE_STATUS_YOUNG_PERSON_ID"),
        F.col("CancellationReasonID").cast("int").alias("CANCELLATION_REASON_ID"),
        F.col("TreatmentResponseID").cast("int").alias("TREATMENT_RESPONSE_ID"),
        F.col("CaseTypeID").cast("int").alias("CASE_TYPE_ID"),
    )
    course = spark.table(iq("chemotherapy_course")).select(
        F.col("ChemotherapyCourseID").cast("int").alias("CHEMOTHERAPY_COURSE_ID"),
        F.col("LineOfTreatmentID").cast("int").alias("LINE_OF_TREATMENT_ID"))
    keyed = (
        cycle.join(cycle_intents(), ["CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID"], "full_outer")
        .join(course, "CHEMOTHERAPY_COURSE_ID", "left")
    )
    keyed = with_lookup(keyed, "performance_status_adult", "PERFORMANCE_STATUS_ADULT", F.col("PERFORMANCE_STATUS_ADULT_ID"))
    keyed = with_lookup(keyed, "performance_status_young_person", "PERFORMANCE_STATUS_YOUNG_PERSON",
                        F.col("PERFORMANCE_STATUS_YOUNG_PERSON_ID"))
    keyed = with_lookup(keyed, "cancellation_reason", "CANCELLATION_REASON", F.col("CANCELLATION_REASON_ID"))
    keyed = with_lookup(keyed, "treatment_response", "TREATMENT_RESPONSE", F.col("TREATMENT_RESPONSE_ID"))
    keyed = with_lookup(keyed, "case_type", "CASE_TYPE", F.col("CASE_TYPE_ID"))
    keyed = with_lookup(keyed, "line_of_treatment", "LINE_OF_TREATMENT", F.col("LINE_OF_TREATMENT_ID"))
    return keyed.select(
        "CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID",
        F.coalesce("CYCLE_IN_TREATMENT_CYCLE", F.lit(False)).alias("CYCLE_IN_TREATMENT_CYCLE"),
        F.coalesce("TREATMENT_INTENT_COUNT", F.lit(0)).alias("TREATMENT_INTENT_COUNT"),
        "PRIMARY_TREATMENT_INTENT_ID", "PRIMARY_TREATMENT_INTENT_DESC",
        F.trim("PRIMARY_TREATMENT_INTENT_SACT3_CODE").alias("PRIMARY_TREATMENT_INTENT_SACT3_CODE"),
        "PRIMARY_TREATMENT_INTENT_PALLIATIVE", "TREATMENT_INTENTS_JSON",
        "PERFORMANCE_STATUS_ADULT_ID", "PERFORMANCE_STATUS_ADULT_DESC",
        "PERFORMANCE_STATUS_YOUNG_PERSON_ID", "PERFORMANCE_STATUS_YOUNG_PERSON_DESC",
        "CANCELLATION_REASON_ID", "CANCELLATION_REASON_DESC",
        F.col("CANCELLATION_REASON_PLANNED_TREATMENT_CHANGE_CODE").alias("CANCELLATION_PLANNED_TREATMENT_CHANGE_CODE"),
        "TREATMENT_RESPONSE_ID", "TREATMENT_RESPONSE_DESC", "CASE_TYPE_ID", "CASE_TYPE_DESC",
        "LINE_OF_TREATMENT_ID", "LINE_OF_TREATMENT_DESC",
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish

# COMMAND ----------

_admin_lookups = ["cancellation_reason", "drug_category", "administration_status", "route", "drug_form", "frequency_code",
                  "duration_unit", "calculation", "dose_unit", "drug_not_given_reason", "drug_removal_reason",
                  "hold_item_reason"]
_admin_sources = (
    [iq(n) for n in ("diary_entry_drug", "diary_entry", "treatment_cycle_diary_entry", "drug", "patient",
                     "prescribed_drug_virtual_drug_product", "virtual_drug_product", "cycle_event_drug", "cycle_event",
                     "cycle_event_drug_dose", "dose")]
    + [iq(n) for n in _admin_lookups]
    + [PERSON_ALIAS, OMOP_CONCEPT, OMOP_REL, T_TERM_MAP, ROUTE_MAP]
)
_dose_sources = [iq(n) for n in ("diary_entry_drug_dose", "diary_entry", "treatment_cycle_diary_entry", "patient",
                                 "dose_unit", "dose_change_reason")] + [PERSON_ALIAS]
_cycle_sources = [iq(n) for n in ("treatment_cycle", "treatment_cycle_treatment_intent", "chemotherapy_course",
                                  "treatment_intent", "performance_status_adult", "performance_status_young_person",
                                  "cancellation_reason", "treatment_response", "case_type", "line_of_treatment")]

for _target, _schema in [(T_DRUG_ADMIN, SCHEMA_DRUG_ADMIN), (T_DOSE_CHANGE, SCHEMA_DOSE_CHANGE),
                         (T_CYCLE_DETAIL, SCHEMA_CYCLE_DETAIL)]:
    assert_target_schema_compatible(_target, _schema)

results.append(publish(
    build_drug_administration, T_DRUG_ADMIN, SCHEMA_DRUG_ADMIN, DRUG_ADMIN_COMMENT,
    ["DIARY_ENTRY_DRUG_ID"], sources=_admin_sources, key_name="ADMINISTRATION_KEY",
))
results.append(publish(
    build_dose_change, T_DOSE_CHANGE, SCHEMA_DOSE_CHANGE, DOSE_CHANGE_COMMENT,
    ["DIARY_ENTRY_DRUG_DOSE_ID"], sources=_dose_sources, key_name="DOSE_CHANGE_KEY",
))
results.append(publish(
    build_cycle_detail, T_CYCLE_DETAIL, SCHEMA_CYCLE_DETAIL, CYCLE_DETAIL_COMMENT,
    ["CHEMOTHERAPY_COURSE_ID", "TREATMENT_CYCLE_ID"], sources=_cycle_sources, key_name="CYCLE_DETAIL_KEY",
))

