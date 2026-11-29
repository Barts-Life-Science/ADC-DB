"""Silver clinical.cancer_drug_dose_change: 2 dataset(s) (IQEMO_SACT_V1, 2026-11-26).

- datasets: clinical_cancer_drug_dose_change, _clinical_cancer_drug_dose_change_metadata
- source: 4_prod.bronze.map_cancer_drug_dose_change (cancer_pipeline / cancer_iqemo_sact)

One row per iQemo dose version (DiaryEntryDrugDoseID) of a SACT drug administration line: the dose history behind
clinical_cancer_drug_administration's current dose, with the change reason and the toxicity grade, pathology value
or measurement that drove it. Shaped like clinical/cancer_treatment_cycle.py.
"""


import pyspark.sql.functions as F
from silver_core.journey_core import _n, _present, read_source, stable_id, subject_key_with_system


from silver_core.table_spec import TableCollector, activate, finalise

SPECS = []
COLLECT = TableCollector(SPECS)
activate(COLLECT)
materialized_view = COLLECT.materialized_view
dp = COLLECT


SRC_CANCER_DRUG_DOSE_CHANGE = "4_prod.bronze.map_cancer_drug_dose_change"


CANCER_DRUG_DOSE_CHANGE_LIFECYCLE_FIELDS = [
    'load_batch_id',
]


CANCER_DRUG_DOSE_CHANGE_LIFECYCLE_COLUMNS = [
    'cancer_drug_dose_change_key',
    'diary_entry_drug_dose_id',
    'load_batch_id',
]


def _lifecycle_source_cancer_drug_dose_change():
    # Assemble dose-version rows with lifecycle and source evidence for the public product and its internal
    # metadata. Deleted and source-removed versions are removed by read_source (ACTIVE_ROWS_V1).
    s = read_source(SRC_CANCER_DRUG_DOSE_CHANGE)
    row_id = s.DIARY_ENTRY_DRUG_DOSE_ID.cast("string")
    skey, ssys = subject_key_with_system(
        [("urn:cerner:person_id", s.PERSON_ID), ("urn:barts:mrn", s.MRN),
         ("https://fhir.nhs.uk/Id/nhs-number", s.NHS_Number)],
        SRC_CANCER_DRUG_DOSE_CHANGE,
        row_id,
    )
    has_cycle = s.CHEMOTHERAPY_COURSE_ID.isNotNull() & s.TREATMENT_CYCLE_ID.isNotNull()
    return s.select(
        stable_id("cancer_drug_dose:iqemo", s.DIARY_ENTRY_DRUG_DOSE_ID).alias("cancer_drug_dose_change_key"),
        s.DIARY_ENTRY_DRUG_DOSE_ID.cast("bigint").alias("diary_entry_drug_dose_id"),
        # Same recipe as clinical_cancer_drug_administration.cancer_drug_administration_key.
        stable_id("cancer_drug_admin:iqemo", s.DIARY_ENTRY_DRUG_ID).alias("cancer_drug_administration_key"),
        s.DIARY_ENTRY_DRUG_ID.cast("bigint").alias("diary_entry_drug_id"),
        s.DIARY_ENTRY_ID.cast("bigint").alias("diary_entry_id"),
        F.when(has_cycle, stable_id("cancer_cycle:iqemo", s.CHEMOTHERAPY_COURSE_ID, s.TREATMENT_CYCLE_ID))
        .alias("cancer_treatment_cycle_key"),
        s.CHEMOTHERAPY_COURSE_ID.cast("bigint").alias("chemotherapy_course_id"),
        s.TREATMENT_CYCLE_ID.cast("bigint").alias("treatment_cycle_id"),
        s.CHEMOTHERAPY_COURSE_ID.cast("string").alias("iqemo_course_id"),
        skey.alias("subject_key"), ssys.alias("subject_id_system"),
        s.PERSON_ID.cast("bigint").alias("person_id"),
        F.when(s.PERSON_ID.isNotNull(), F.lit("resolved"))
        .when(_present(s.MRN) | _present(s.NHS_Number), F.lit("provisional"))
        .otherwise(F.lit("unresolved")).alias("identity_status"),
        s.IQEMO_DRUG_ID.alias("drug_source_code"),
        s.PRESCRIBED_DOSE.cast("decimal(38,6)").alias("prescribed_dose"),
        s.DOSE_UNIT_PRESCRIBED.alias("prescribed_dose_unit"),
        s.CALCULATED_DOSE.cast("decimal(38,6)").alias("calculated_dose"),
        s.DOSE_UNIT_CALCULATED.alias("calculated_dose_unit"),
        s.FINAL_ML.cast("decimal(38,6)").alias("final_volume_ml"),
        s.CURRENT_DOSE.alias("current_dose_ind"),
        s.DATE_CHANGED.alias("changed_datetime"),
        s.DOSE_CHANGE_REASON_ID.cast("int").alias("dose_change_reason_id"),
        s.DOSE_CHANGE_REASON_DESC.alias("dose_change_reason"),
        s.MANUAL_CHANGE.alias("manual_change_ind"),
        s.VERBAL_CONSENT_RECEIVED.alias("verbal_consent_ind"),
        s.DOSE_MESSAGE.alias("dose_message"),
        s.DOSE_HISTORY.alias("dose_history_text"),
        s.CHANGED_BY_USER_ID.cast("bigint").alias("changed_by_iqemo_user_id"),
        s.ASSESSMENT_ITEM_ID.cast("bigint").alias("toxicity_assessment_item_id"),
        s.ASSESSMENT_ITEM_GRADE.cast("int").alias("toxicity_grade"),
        s.PATIENT_ASSESSMENT_ITEM_SCORE_ID.cast("bigint").alias("patient_assessment_item_score_id"),
        s.PATHOLOGY_RESULT_ID.cast("bigint").alias("iqemo_pathology_result_id"),
        s.PATHOLOGY_TEST_RESULT.cast("decimal(38,6)").alias("pathology_test_value"),
        s.PATIENT_MEASUREMENT_ID.cast("bigint").alias("patient_measurement_id"),
        s.CYCLE_ACTION_ID.cast("bigint").alias("cycle_action_id"),
        F.lit("active").alias("record_status"),
        F.lit(SRC_CANCER_DRUG_DOSE_CHANGE).alias("source_table"),
        row_id.alias("source_row_id"),
        F.coalesce(s.SOURCE_DATE_UPDATED, s.SOURCE_DATE_CREATED).alias("source_update_timestamp"),
        F.date_format(s.ADC_UPDT, "yyyyMMddHHmmss").alias("load_batch_id"),
        s.ADC_UPDT.alias("loaded_at"),
    )


@materialized_view(
    name=_n("journey_clinical.cancer_drug_dose_change"),
    refresh_policy="auto",
)
def cancer_drug_dose_change():
    # Build the declared dataset: one dose version of an iQemo SACT drug administration line.
    return _lifecycle_source_cancer_drug_dose_change().drop(*CANCER_DRUG_DOSE_CHANGE_LIFECYCLE_FIELDS)


@materialized_view(
    name=_n('journey_clinical._cancer_drug_dose_change_metadata'),
    refresh_policy="auto",
)
def cancer_drug_dose_change_lifecycle():
    # Build the declared dataset: internal batch metadata for clinical_cancer_drug_dose_change; same row grain as
    # the research table. Join keys: cancer_drug_dose_change_key, diary_entry_drug_dose_id.
    return (_lifecycle_source_cancer_drug_dose_change()).select(*CANCER_DRUG_DOSE_CHANGE_LIFECYCLE_COLUMNS)


VALUE_POLICIES = {}


WRAP_POLICY = frozenset()


finalise(SPECS, VALUE_POLICIES, WRAP_POLICY)


COMMENTS = {
    'clinical_cancer_drug_dose_change': {
        'table': ('One dose version of an iQemo SACT drug administration line: every dose set or changed, with the '
                  'reason, whether it is the dose in force, and the toxicity grade, pathology value or measurement '
                  'behind it. Joins clinical_cancer_drug_administration on cancer_drug_administration_key.'),
        'columns': {
            'cancer_drug_dose_change_key': 'Deterministic SHA-256 key of the dose version (namespace cancer_drug_dose:iqemo, DiaryEntryDrugDoseID).',
            'diary_entry_drug_dose_id': 'iQemo DiaryEntryDrugDoseID: native id of the dose version; primary-key component.',
            'cancer_drug_administration_key': 'Key of the administration line in clinical_cancer_drug_administration.',
            'diary_entry_drug_id': 'iQemo DiaryEntryDrugID of the administration line.',
            'diary_entry_id': 'iQemo DiaryEntryID of the treatment appointment.',
            'cancer_treatment_cycle_key': 'Key of the cycle in clinical_cancer_treatment_cycle; NULL when the appointment has no course and cycle.',
            'chemotherapy_course_id': 'iQemo course id of the appointment.',
            'treatment_cycle_id': 'iQemo per-course cycle sequence of the appointment.',
            'iqemo_course_id': 'iQemo course id as text; joins clinical_cancer_treatment.iqemo_course_id.',
            'subject_key': 'Deterministic subject key from the strongest identifier: person_id, then MRN, then NHS number.',
            'subject_id_system': 'Identifier system subject_key was built from.',
            'person_id': 'Millennium PERSON_ID from the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting.',
            'identity_status': 'resolved (person_id set), provisional (an MRN or NHS number but no person), unresolved.',
            'drug_source_code': 'iQemo DrugID of the dose version.',
            'prescribed_dose': 'Prescribed dose of this version, in prescribed_dose_unit.',
            'prescribed_dose_unit': 'Prescribed dose unit.',
            'calculated_dose': 'Calculated dose of this version, in calculated_dose_unit.',
            'calculated_dose_unit': 'Calculated dose unit.',
            'final_volume_ml': 'Final volume in ml.',
            'current_dose_ind': 'True for the version in force for the administration line.',
            'changed_datetime': 'Time the dose was set or changed.',
            'dose_change_reason_id': 'iQemo dose change reason id.',
            'dose_change_reason': 'iQemo dose change reason.',
            'manual_change_ind': 'True when changed by hand rather than by an iQemo rule.',
            'verbal_consent_ind': 'True when verbal consent was recorded for the change.',
            'dose_message': 'Free-text dose message.',
            'dose_history_text': 'Free-text dose history recorded by iQemo.',
            'changed_by_iqemo_user_id': 'iQemo user who set the dose (iQemo user table not landed).',
            'toxicity_assessment_item_id': 'iQemo assessment (toxicity) item behind the change.',
            'toxicity_grade': 'Grade of that item behind the change.',
            'patient_assessment_item_score_id': 'iQemo patient assessment item score behind the change.',
            'iqemo_pathology_result_id': 'iQemo pathology result id behind the change (iQemo PathologyResult is not landed).',
            'pathology_test_value': 'Pathology test value behind the change.',
            'patient_measurement_id': 'iQemo patient measurement (height, weight, BSA) behind the dose.',
            'cycle_action_id': 'iQemo cycle action rule id behind the change.',
            'record_status': 'Always active: deleted and source-removed iQemo rows do not reach silver (ACTIVE_ROWS_V1).',
            'source_table': 'Bronze source table.',
            'source_row_id': 'DiaryEntryDrugDoseID as text.',
            'source_update_timestamp': 'iQemo DateUpdated of the version, else DateCreated.',
            'loaded_at': 'Bronze processing time (map_cancer_drug_dose_change.ADC_UPDT).',
        },
    },
    '_clinical_cancer_drug_dose_change_metadata': {
        'table': ('Internal batch metadata for clinical_cancer_drug_dose_change; same row grain as the research '
                  'table. Join keys: cancer_drug_dose_change_key, diary_entry_drug_dose_id.'),
        'columns': {
            'cancer_drug_dose_change_key': 'Deterministic v2 key carried unchanged from the public parent; joins one lifecycle row to that research row.',
            'diary_entry_drug_dose_id': 'Native source identifier carried unchanged from the public parent; joins one lifecycle row to that research row.',
            'load_batch_id': 'Bronze processing time of the row as yyyyMMddHHmmss.',
        },
    },
}
