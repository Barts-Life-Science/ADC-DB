"""Silver clinical.cancer_drug_administration: 2 dataset(s) (IQEMO_SACT_V1, 2026-11-26).

- datasets: clinical_cancer_drug_administration, _clinical_cancer_drug_administration_metadata
- source: 4_prod.bronze.map_cancer_drug_administration (cancer_pipeline / cancer_iqemo_sact)

One row per iQemo drug administration line (DiaryEntryDrugID): a drug on a treatment appointment, whatever its
outcome. It is the drugs-actually-given layer beneath clinical_cancer_treatment (course grain, regimen drugs) and
clinical_cancer_treatment_cycle, and joins them on iqemo_course_id and cancer_treatment_cycle_key.
Shaped like clinical/cancer_treatment_cycle.py (a research table plus its lifecycle companion).
"""


import pyspark.sql.functions as F
from silver_core.journey_core import _n, _present, read_source, stable_id, subject_key_with_system


from silver_core.table_spec import TableCollector, activate, finalise

SPECS = []
COLLECT = TableCollector(SPECS)
activate(COLLECT)
materialized_view = COLLECT.materialized_view
dp = COLLECT


SRC_CANCER_DRUG_ADMINISTRATION = "4_prod.bronze.map_cancer_drug_administration"

# IQEMO_ADMINISTERED_V1: iQemo AdministrationStatus codes that record the drug reaching the patient.
# 1 administration commenced, 3 partially administered, 4 supplied to patient (oral / take-home), 6 self administered.
# 0 not given is FALSE. 5 checked, 7 (not in the lookup) and no outcome are NULL: not established either way.
ADMINISTERED_CODES = (1, 3, 4, 6)
NOT_ADMINISTERED_CODES = (0,)


CANCER_DRUG_ADMINISTRATION_LIFECYCLE_FIELDS = [
    'load_batch_id',
]


CANCER_DRUG_ADMINISTRATION_LIFECYCLE_COLUMNS = [
    'cancer_drug_administration_key',
    'diary_entry_drug_id',
    'load_batch_id',
]


def administered_flag(status_code):
    """IQEMO_ADMINISTERED_V1: TRUE for the given/supplied codes, FALSE for not given, NULL when not established."""
    return (F.when(status_code.isin(*ADMINISTERED_CODES), F.lit(True))
            .when(status_code.isin(*NOT_ADMINISTERED_CODES), F.lit(False)))


def cycle_key(course_id, cycle_id):
    """The clinical_cancer_treatment_cycle key of a (course, cycle) pair, by the same recipe; NULL without both ids."""
    return F.when(course_id.isNotNull() & cycle_id.isNotNull(), stable_id("cancer_cycle:iqemo", course_id, cycle_id))


def _lifecycle_source_cancer_drug_administration():
    # Assemble drug administration rows with lifecycle and source evidence for the public product and its
    # internal metadata. Bronze rows that are not active (SOURCE_PRESENT_IND 0, ACTIVE_IND 0 = iQemo delete) are
    # removed by read_source (ACTIVE_ROWS_V1).
    s = read_source(SRC_CANCER_DRUG_ADMINISTRATION)
    row_id = s.DIARY_ENTRY_DRUG_ID.cast("string")
    skey, ssys = subject_key_with_system(
        [("urn:cerner:person_id", s.PERSON_ID), ("urn:barts:mrn", s.MRN),
         ("https://fhir.nhs.uk/Id/nhs-number", s.NHS_Number)],
        SRC_CANCER_DRUG_ADMINISTRATION,
        row_id,
    )
    status = s.ADMINISTRATION_STATUS_CODE.cast("int")
    return s.select(
        stable_id("cancer_drug_admin:iqemo", s.DIARY_ENTRY_DRUG_ID).alias("cancer_drug_administration_key"),
        s.DIARY_ENTRY_DRUG_ID.cast("bigint").alias("diary_entry_drug_id"),
        s.DIARY_ENTRY_ID.cast("bigint").alias("diary_entry_id"),
        cycle_key(s.CHEMOTHERAPY_COURSE_ID, s.TREATMENT_CYCLE_ID).alias("cancer_treatment_cycle_key"),
        s.CHEMOTHERAPY_COURSE_ID.cast("bigint").alias("chemotherapy_course_id"),
        s.TREATMENT_CYCLE_ID.cast("bigint").alias("treatment_cycle_id"),
        s.CHEMOTHERAPY_COURSE_ID.cast("string").alias("iqemo_course_id"),
        s.CYCLE_DAY.cast("int").alias("cycle_day"),
        s.EPISODE_ID.cast("bigint").alias("iqemo_episode_id"),
        skey.alias("subject_key"), ssys.alias("subject_id_system"),
        s.PERSON_ID.cast("bigint").alias("person_id"),
        F.when(s.PERSON_ID.isNotNull(), F.lit("resolved"))
        .when(_present(s.MRN) | _present(s.NHS_Number), F.lit("provisional"))
        .otherwise(F.lit("unresolved")).alias("identity_status"),
        s.link_status.alias("person_link_status"),
        # appointment
        s.APPOINTMENT_START_DT_TM.alias("scheduled_datetime"),
        s.APPOINTMENT_END_DT_TM.alias("scheduled_end_datetime"),
        s.ARRIVED_DT_TM.alias("arrived_datetime"),
        s.PATIENT_LEFT_DT_TM.alias("left_datetime"),
        F.coalesce(s.APPOINTMENT_CANCELLED, F.lit(False)).alias("appointment_cancelled_ind"),
        s.APPOINTMENT_CANCELLED_DT_TM.alias("appointment_cancelled_datetime"),
        s.APPOINTMENT_CANCELLATION_REASON_DESC.alias("appointment_cancellation_reason"),
        # outcome
        status.alias("administration_status_code"),
        s.ADMINISTRATION_STATUS_DESC.alias("administration_status_display"),
        administered_flag(status).alias("administered_ind"),
        F.lit("IQEMO_ADMINISTERED_V1").alias("administered_rule_id"),
        s.START_DT_TM.alias("administration_start_datetime"),
        s.END_DT_TM.alias("administration_end_datetime"),
        s.GIVEN_DT_TM.alias("outcome_recorded_datetime"),
        s.CHECKED_DT_TM.alias("checked_datetime"),
        s.DISPENSED_DT_TM.alias("dispensed_datetime"),
        s.DATE_REQUIRED_DT_TM.alias("required_datetime"),
        # drug and coding
        F.lit("urn:iqemo:drug-id").alias("drug_source_system"),
        s.IQEMO_DRUG_ID.alias("drug_source_code"),
        s.DRUG_NAME.alias("drug_source_display"),
        s.DRUG_VTMID.alias("drug_vtm_code"),
        s.DRUG_VPID.alias("drug_vpid"),
        s.DRUG_APID.alias("drug_apid"),
        s.DRUG_BNF_CODE.alias("drug_bnf_code"),
        s.DRUG_CATEGORY_DESC.alias("drug_category"),
        s.DRUG_CLINICAL_TRIAL.alias("clinical_trial_drug_ind"),
        s.DRUG_SNOMED_CODE.alias("drug_snomed_code"),
        s.DRUG_SNOMED_DISPLAY.alias("drug_snomed_display"),
        s.DRUG_CONCEPT_ID.cast("bigint").alias("drug_omop_concept_id"),
        s.DRUG_CONCEPT_CODE.alias("drug_omop_concept_code"),
        s.DRUG_CONCEPT_NAME.alias("drug_omop_concept_name"),
        s.DRUG_MAPPING_STATUS.alias("drug_map_status"),
        s.DRUG_MAPPING_RULE_ID.alias("drug_map_rule_id"),
        F.lit("IQEMO_DRUG_CODING_V1").alias("drug_map_version"),
        s.DRUG_CONCEPT_CANDIDATES_JSON.alias("drug_map_candidates_json"),
        # dose
        s.PRESCRIBED_DOSE.cast("decimal(38,6)").alias("prescribed_dose"),
        s.DOSE_UNIT_PRESCRIBED.alias("prescribed_dose_unit"),
        s.CALCULATED_DOSE.cast("decimal(38,6)").alias("calculated_dose"),
        s.DOSE_UNIT_CALCULATED.alias("calculated_dose_unit"),
        s.DOSE_UNIT_NATIONAL_CODE.alias("dose_unit_dmd_code"),
        s.CALCULATION_DESC.alias("dose_calculation"),
        s.REGIMEN_DOSE_CAP.cast("decimal(38,6)").alias("regimen_dose_cap"),
        s.HAS_DOSE_HISTORY.alias("dose_changed_ind"),
        s.CYCLE_EVENT_DRUG_ID.alias("cycle_event_drug_id"),
        s.PROTOCOL_CYCLE_DAY.cast("int").alias("protocol_cycle_day"),
        s.PROTOCOL_DOSE_VALUE.cast("decimal(38,6)").alias("protocol_dose"),
        s.PROTOCOL_DOSE_UNIT_PRESCRIBED.alias("protocol_dose_unit"),
        s.PROTOCOL_DOSE_CAP.cast("decimal(38,6)").alias("protocol_dose_cap"),
        s.AMOUNT_GIVEN.cast("decimal(38,6)").alias("amount_given"),
        s.ML_GIVEN.cast("decimal(38,6)").alias("volume_given_ml"),
        s.TOTAL_VOLUME.cast("decimal(38,6)").alias("total_volume_ml"),
        s.INFUSION_RATE.cast("decimal(38,6)").alias("infusion_rate"),
        # how
        s.ROUTE_DESC.alias("route_display"),
        s.ROUTE_SNOMED_CODE.alias("route_snomed_code"),
        s.ROUTE_NATIONAL_CODE.alias("route_dmd_code"),
        s.DRUG_FORM_DESC.alias("form_display"),
        s.FREQUENCY_CODE.alias("frequency_code"),
        s.MINIMUM_DURATION.cast("int").alias("minimum_duration"),
        s.MAXIMUM_DURATION.cast("int").alias("maximum_duration"),
        s.DURATION_UNIT_DESC.alias("duration_unit"),
        s.DURATION_HOURS.cast("int").alias("duration_hours"),
        s.DURATION_MINUTES.cast("int").alias("duration_minutes"),
        s.QUANTITY.cast("int").alias("quantity"),
        s.QUANTITY_DISPENSED.cast("int").alias("quantity_dispensed"),
        s.NOT_DISPENSED.alias("not_dispensed_ind"),
        s.DISPENSED_VPID.alias("dispensed_vpid"),
        s.DISPENSED_PRODUCT_COUNT.cast("int").alias("dispensed_product_count"),
        s.DISPENSED_PRODUCTS_JSON.alias("dispensed_products_json"),
        # why not
        s.NOT_GIVEN_REASON_DESC.alias("not_given_reason"),
        s.PARTIAL_ADMIN_REASON_ID.cast("int").alias("partial_admin_reason_id"),
        s.REMOVAL_REASON_DESC.alias("removal_reason"),
        s.REMOVAL_DT_TM.alias("removal_datetime"),
        s.HOLD_REASON_DESC.alias("hold_reason"),
        s.ON_HOLD_REASON_TEXT.alias("on_hold_reason_text"),
        # schedule position and product
        s.DRUG_ORDER.cast("int").alias("drug_order"),
        s.DRUG_GROUP.cast("int").alias("drug_group"),
        s.TREATMENT_STAGE.cast("int").alias("treatment_stage"),
        s.PRE_CHEMO.alias("pre_chemo_ind"),
        s.TAKE_OUT_DAY.cast("int").alias("take_out_day"),
        s.TIME_OF_DAY.alias("time_of_day"),
        s.BATCH_NUMBER.alias("batch_number"),
        s.EXPIRY_DATE.alias("expiry_date_text"),
        s.DILUENT_BATCH_NUMBER.alias("diluent_batch_number"),
        s.DILUENT_EXPIRY_DATE.alias("diluent_expiry_date_text"),
        s.COMMENTS.alias("comments"),
        s.ADMINISTRATION_COMMENT.alias("administration_comment"),
        s.SPECIAL_INSTRUCTIONS.alias("special_instructions"),
        F.coalesce(s.CANCELLED, F.lit(False)).alias("drug_line_cancelled_ind"),
        s.GIVEN_BY_USER_ID.cast("bigint").alias("given_by_iqemo_user_id"),
        s.GIVEN_SECOND_USER_ID.cast("bigint").alias("given_second_iqemo_user_id"),
        s.CHECKED_BY_USER_ID.cast("bigint").alias("checked_by_iqemo_user_id"),
        s.PRESCRIBED_BY_USER_ID.cast("bigint").alias("prescribed_by_iqemo_user_id"),
        # lifecycle
        F.lit("active").alias("record_status"),
        F.lit(SRC_CANCER_DRUG_ADMINISTRATION).alias("source_table"),
        row_id.alias("source_row_id"),
        F.coalesce(s.SOURCE_DATE_UPDATED, s.SOURCE_DATE_CREATED).alias("source_update_timestamp"),
        F.date_format(s.ADC_UPDT, "yyyyMMddHHmmss").alias("load_batch_id"),
        s.ADC_UPDT.alias("loaded_at"),
    )


@materialized_view(
    name=_n("journey_clinical.cancer_drug_administration"),
    refresh_policy="auto",
)
def cancer_drug_administration():
    # Build the declared dataset: one iQemo SACT drug administration line, with its outcome, dose and coding.
    return _lifecycle_source_cancer_drug_administration().drop(*CANCER_DRUG_ADMINISTRATION_LIFECYCLE_FIELDS)


@materialized_view(
    name=_n('journey_clinical._cancer_drug_administration_metadata'),
    refresh_policy="auto",
)
def cancer_drug_administration_lifecycle():
    # Build the declared dataset: internal batch metadata for clinical_cancer_drug_administration; same row grain
    # as the research table. Join keys: cancer_drug_administration_key, diary_entry_drug_id.
    return (_lifecycle_source_cancer_drug_administration()).select(*CANCER_DRUG_ADMINISTRATION_LIFECYCLE_COLUMNS)


VALUE_POLICIES = {}


WRAP_POLICY = frozenset()


finalise(SPECS, VALUE_POLICIES, WRAP_POLICY)


_ADMIN_COLUMN_COMMENTS = {
    'cancer_drug_administration_key': 'Deterministic SHA-256 key of the iQemo administration line (namespace cancer_drug_admin:iqemo, DiaryEntryDrugID).',
    'diary_entry_drug_id': 'iQemo DiaryEntryDrugID: native id of the administration line; primary-key component.',
    'diary_entry_id': 'iQemo DiaryEntryID: the treatment appointment the line belongs to.',
    'cancer_treatment_cycle_key': 'Key of the cycle in clinical_cancer_treatment_cycle (same recipe); NULL when the appointment has no course and cycle.',
    'chemotherapy_course_id': 'iQemo course id of the appointment.',
    'treatment_cycle_id': 'iQemo per-course cycle sequence of the appointment.',
    'iqemo_course_id': 'iQemo course id as text; joins clinical_cancer_treatment.iqemo_course_id.',
    'cycle_day': 'Day of the cycle on which the appointment falls.',
    'iqemo_episode_id': 'iQemo episode (diagnosis episode) of the appointment.',
    'subject_key': 'Deterministic subject key from the strongest identifier: person_id, then MRN, then NHS number.',
    'subject_id_system': 'Identifier system subject_key was built from.',
    'person_id': 'Millennium PERSON_ID from the cancer_pipeline iQemo link; NULL when unlinked, ambiguous or conflicting.',
    'identity_status': 'resolved (person_id set), provisional (an MRN or NHS number but no person), unresolved.',
    'person_link_status': 'Bronze link outcome: LINKED_BOTH, LINKED_MRN, LINKED_NHS, CONFLICT, AMBIGUOUS, UNLINKED.',
    'scheduled_datetime': 'Scheduled start of the treatment appointment; future bookings included.',
    'scheduled_end_datetime': 'Scheduled end of the treatment appointment.',
    'arrived_datetime': 'Time the patient arrived for the appointment.',
    'left_datetime': 'Time the patient left the appointment.',
    'appointment_cancelled_ind': 'True when the appointment was cancelled.',
    'appointment_cancelled_datetime': 'Time the appointment was cancelled.',
    'appointment_cancellation_reason': 'iQemo cancellation reason of the appointment.',
    'administration_status_code': 'iQemo administration outcome code: 0 not given, 1 administration commenced, 3 partially administered, 4 supplied to patient, 5 checked, 6 self administered, 7 not in the iQemo lookup; NULL = no outcome recorded.',
    'administration_status_display': 'iQemo description of administration_status_code; NULL for 7 and for no outcome.',
    'administered_ind': 'IQEMO_ADMINISTERED_V1: true for codes 1, 3, 4, 6 (the drug reached the patient, including oral supply); false for 0; NULL when not established.',
    'administered_rule_id': 'Rule that set administered_ind.',
    'administration_start_datetime': 'Administration start time recorded on the line.',
    'administration_end_datetime': 'Administration end time; rarely recorded in iQemo.',
    'outcome_recorded_datetime': 'Time the administration outcome was recorded.',
    'checked_datetime': 'Pre-administration check time.',
    'dispensed_datetime': 'Pharmacy dispensing time.',
    'required_datetime': 'Date the drug is required.',
    'drug_source_system': 'Coding system of drug_source_code (iQemo drug record id).',
    'drug_source_code': 'iQemo DrugID.',
    'drug_source_display': 'iQemo drug name, verbatim (may include a brand in brackets).',
    'drug_vtm_code': 'iQemo VTMID, verbatim: a dm+d virtual therapeutic moiety, or a local code for trial and local drugs.',
    'drug_vpid': 'dm+d virtual product id on the iQemo drug record.',
    'drug_apid': 'dm+d actual product id on the iQemo drug record.',
    'drug_bnf_code': 'BNF code on the iQemo drug record.',
    'drug_category': 'iQemo drug category.',
    'clinical_trial_drug_ind': 'iQemo flag: the drug record is a clinical-trial drug.',
    'drug_snomed_code': 'SNOMED CT id of the drug (the VTMID when it is a numeric SNOMED id); NULL for local codes.',
    'drug_snomed_display': 'UK name of drug_snomed_code (dm+d VTM name, else SNOMED concept name).',
    'drug_omop_concept_id': 'OMOP standard drug concept (IQEMO_DRUG_CODING_V1); NULL when unmapped, a combination or multi-ingredient.',
    'drug_omop_concept_code': 'Concept code of drug_omop_concept_id.',
    'drug_omop_concept_name': 'Concept name of drug_omop_concept_id.',
    'drug_map_status': 'VTM_MAPS_TO, MULTI_INGREDIENT, TERM_MAP_EXACT_NAME, TERM_MAP_EXACT_SYNONYM, TERM_MAP_OVERRIDE, COMBINATION_NAME or UNMAPPED.',
    'drug_map_rule_id': 'Rule that produced the concept: IQEMO_VTM_SNOMED_MAPS_TO_V1 or IQEMO_DRUG_NAME_TERM_MAP_V1.',
    'drug_map_version': 'Version of the drug coding rules.',
    'drug_map_candidates_json': 'MULTI_INGREDIENT only: JSON list of the standard concepts the VTM maps to.',
    'prescribed_dose': 'Current prescribed dose of the line, in prescribed_dose_unit.',
    'prescribed_dose_unit': 'Prescribed dose unit (for example mg/m2).',
    'calculated_dose': 'Current calculated dose of the line, in calculated_dose_unit.',
    'calculated_dose_unit': 'Calculated dose unit (for example mg).',
    'dose_unit_dmd_code': 'dm+d unit of measure code of the dose unit.',
    'dose_calculation': 'iQemo dose calculation basis (for example per m2, per kg, flat).',
    'regimen_dose_cap': 'Regimen dose cap on the line.',
    'dose_changed_ind': 'True when the dose changed; every version is in clinical_cancer_drug_dose_change.',
    'cycle_event_drug_id': 'iQemo cycle-template drug the line was generated from.',
    'protocol_cycle_day': 'Cycle day of the template event.',
    'protocol_dose': 'Protocol dose of the template drug, in protocol_dose_unit.',
    'protocol_dose_unit': 'Prescribed unit of the protocol dose.',
    'protocol_dose_cap': 'Dose cap on the template drug.',
    'amount_given': 'Amount given; rarely recorded.',
    'volume_given_ml': 'Volume given in ml.',
    'total_volume_ml': 'Total volume of the prepared product in ml.',
    'infusion_rate': 'Infusion rate.',
    'route_display': 'iQemo route name.',
    'route_snomed_code': 'SNOMED CT route of administration: the code on the iQemo route record when it has one, else the IQEMO_SNOMED_MAP_V1 Opus-verified mapping of the route (3_lookup.omop.iqemo_route_snomed_map; provenance in bronze map_cancer_drug_administration ROUTE_MAP_*).',
    'route_dmd_code': 'dm+d route code on the iQemo route record.',
    'form_display': 'iQemo drug form.',
    'frequency_code': 'iQemo frequency code.',
    'minimum_duration': 'Minimum administration duration, in duration_unit.',
    'maximum_duration': 'Maximum administration duration, in duration_unit.',
    'duration_unit': 'iQemo duration unit.',
    'duration_hours': 'Scheduled administration hours.',
    'duration_minutes': 'Scheduled administration minutes.',
    'quantity': 'Quantity on the line.',
    'quantity_dispensed': 'Quantity dispensed.',
    'not_dispensed_ind': 'iQemo flag: not dispensed.',
    'dispensed_vpid': 'dm+d VPID of the prescribed product when exactly one distinct product is recorded.',
    'dispensed_product_count': 'Number of dm+d virtual products prescribed for the line.',
    'dispensed_products_json': 'JSON list of every prescribed product: id, VPID, product name, tablet size, quantity.',
    'not_given_reason': 'iQemo reason the drug was not given.',
    'partial_admin_reason_id': 'iQemo partial-administration reason id (no matching description in the landed lookup).',
    'removal_reason': 'iQemo reason the drug was removed from the appointment.',
    'removal_datetime': 'Time the drug was removed.',
    'hold_reason': 'iQemo reason the drug was put on hold.',
    'on_hold_reason_text': 'Free-text on-hold reason.',
    'drug_order': 'Order of the drug on the appointment.',
    'drug_group': 'iQemo drug group number on the appointment.',
    'treatment_stage': 'iQemo treatment stage code of the line.',
    'pre_chemo_ind': 'iQemo flag: pre-chemotherapy drug.',
    'take_out_day': 'Take-home day number.',
    'time_of_day': 'Time of day the drug is scheduled.',
    'batch_number': 'Product batch number.',
    'expiry_date_text': 'Product expiry date as recorded (free text in iQemo).',
    'diluent_batch_number': 'Diluent batch number.',
    'diluent_expiry_date_text': 'Diluent expiry date as recorded.',
    'comments': 'Free-text comments on the line.',
    'administration_comment': 'Free-text administration comment.',
    'special_instructions': 'Free-text special instructions.',
    'drug_line_cancelled_ind': 'True when the drug line itself was cancelled.',
    'given_by_iqemo_user_id': 'iQemo user who recorded the outcome (iQemo user table not landed).',
    'given_second_iqemo_user_id': 'Second iQemo user on the outcome.',
    'checked_by_iqemo_user_id': 'iQemo user who checked before administration.',
    'prescribed_by_iqemo_user_id': 'iQemo user who prescribed the line.',
    'record_status': 'Always active: deleted and source-removed iQemo rows do not reach silver (ACTIVE_ROWS_V1).',
    'source_table': 'Bronze source table.',
    'source_row_id': 'DiaryEntryDrugID as text.',
    'source_update_timestamp': 'iQemo DateUpdated of the line, else DateCreated.',
    'loaded_at': 'Bronze processing time (map_cancer_drug_administration.ADC_UPDT).',
}

COMMENTS = {
    'clinical_cancer_drug_administration': {
        'table': ('One iQemo SACT drug administration line: a drug on a treatment appointment, with its outcome, '
                  'dose (current, calculated and protocol), route, timing, dispensed dm+d product and SNOMED/OMOP '
                  'drug coding. Every outcome is kept; administered_ind marks the drug reaching the patient. Joins '
                  'clinical_cancer_treatment_cycle on cancer_treatment_cycle_key and clinical_cancer_treatment on '
                  'iqemo_course_id.'),
        'columns': _ADMIN_COLUMN_COMMENTS,
    },
    '_clinical_cancer_drug_administration_metadata': {
        'table': ('Internal batch metadata for clinical_cancer_drug_administration; same row grain as the research '
                  'table. Join keys: cancer_drug_administration_key, diary_entry_drug_id.'),
        'columns': {
            'cancer_drug_administration_key': 'Deterministic v2 key carried unchanged from the public parent; joins one lifecycle row to that research row.',
            'diary_entry_drug_id': 'Native source identifier carried unchanged from the public parent; joins one lifecycle row to that research row.',
            'load_batch_id': 'Bronze processing time of the row as yyyyMMddHHmmss.',
        },
    },
}
