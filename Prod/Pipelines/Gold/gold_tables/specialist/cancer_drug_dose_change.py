"""Gold specialist.cancer_drug_dose_change: 2 dataset(s) (IQEMO_SACT_V1, 2026-11-26).

- datasets: _qc_clinical_cancer_drug_dose_change, clinical_cancer_drug_dose_change
- written by ~/work/iqemo_integration_20261126/tools/gen_gold_phase1.py in the shape of
  gold_tables/specialist/cancer_treatment.py (research surface + person scope); edit this file directly from now on.
"""


from gold_core.gold_core import _n, spark
from gold_core.gold_spec import DatasetCollector, GoldRules, QcBinding, activate, finalise


GOLD_SPECS = []
dp = DatasetCollector(GOLD_SPECS)
activate(dp)


# ==== journey_clinical.cancer_drug_dose_change ====

# Every silver column is published (gold withholds nothing); no column is repaired.
CLINICAL_CANCER_DRUG_DOSE_CHANGE_SELECT = ['`cancer_drug_dose_change_key` AS `cancer_drug_dose_change_key`',
 '`diary_entry_drug_dose_id` AS `diary_entry_drug_dose_id`',
 '`cancer_drug_administration_key` AS `cancer_drug_administration_key`',
 '`diary_entry_drug_id` AS `diary_entry_drug_id`',
 '`diary_entry_id` AS `diary_entry_id`',
 '`cancer_treatment_cycle_key` AS `cancer_treatment_cycle_key`',
 '`chemotherapy_course_id` AS `chemotherapy_course_id`',
 '`treatment_cycle_id` AS `treatment_cycle_id`',
 '`iqemo_course_id` AS `iqemo_course_id`',
 '`subject_key` AS `subject_key`',
 '`subject_id_system` AS `subject_id_system`',
 '`person_id` AS `person_id`',
 '`identity_status` AS `identity_status`',
 '`drug_source_code` AS `drug_source_code`',
 '`prescribed_dose` AS `prescribed_dose`',
 '`prescribed_dose_unit` AS `prescribed_dose_unit`',
 '`calculated_dose` AS `calculated_dose`',
 '`calculated_dose_unit` AS `calculated_dose_unit`',
 '`final_volume_ml` AS `final_volume_ml`',
 '`current_dose_ind` AS `current_dose_ind`',
 '`changed_datetime` AS `changed_datetime`',
 '`dose_change_reason_id` AS `dose_change_reason_id`',
 '`dose_change_reason` AS `dose_change_reason`',
 '`manual_change_ind` AS `manual_change_ind`',
 '`verbal_consent_ind` AS `verbal_consent_ind`',
 '`dose_message` AS `dose_message`',
 '`dose_history_text` AS `dose_history_text`',
 '`changed_by_iqemo_user_id` AS `changed_by_iqemo_user_id`',
 '`toxicity_assessment_item_id` AS `toxicity_assessment_item_id`',
 '`toxicity_grade` AS `toxicity_grade`',
 '`patient_assessment_item_score_id` AS `patient_assessment_item_score_id`',
 '`iqemo_pathology_result_id` AS `iqemo_pathology_result_id`',
 '`pathology_test_value` AS `pathology_test_value`',
 '`patient_measurement_id` AS `patient_measurement_id`',
 '`cycle_action_id` AS `cycle_action_id`',
 '`record_status` AS `record_status`',
 '`source_table` AS `source_table`',
 '`source_row_id` AS `source_row_id`',
 '`source_update_timestamp` AS `source_update_timestamp`',
 '`loaded_at` AS `loaded_at`']


CLINICAL_CANCER_DRUG_DOSE_CHANGE_MANDATORY_RULES = {
    # The research surface: current rows (record_status = 'active') of a resolved person
    # (identity_status = 'resolved'), as clinical_cancer_treatment. Silver keeps the rest.
    "research_surface": "(identity_status = 'resolved') AND (record_status = 'active')",
}


CLINICAL_CANCER_DRUG_DOSE_CHANGE_ADVISORY_RULES = {
    # Count what the research surface removed, one reason each (the drop rule has already removed them).
    "gold.clinical.cancer_drug_dose_change.identity_status.default_view_resolved": "identity_status = 'resolved'",
    "gold.clinical.cancer_drug_dose_change.record_status.default_view_active": "record_status = 'active'",
}


# INSR_W3 W3.02 (C0 ruling 1): rows of a spine person with no encounter and no clinical data leave gold;
# silver keeps them. NULL-person and orphan rows pass (_qc_person_in_scope is TRUE).
CLINICAL_CANCER_DRUG_DOSE_CHANGE_PERSON_SCOPE_RULES = {
    "gold.clinical.cancer_drug_dose_change.person_id.person_in_scope": "`_qc_person_in_scope`",
}


@dp.materialized_view(
    name=_n("gold_qc._clinical_cancer_drug_dose_change"),
    refresh_policy="auto",
)
@dp.expect_all_or_drop(CLINICAL_CANCER_DRUG_DOSE_CHANGE_MANDATORY_RULES)
@dp.expect_all(CLINICAL_CANCER_DRUG_DOSE_CHANGE_ADVISORY_RULES)
@dp.expect_all_or_drop(CLINICAL_CANCER_DRUG_DOSE_CHANGE_PERSON_SCOPE_RULES)
def _gold_qc_clinical_cancer_drug_dose_change():
    """Quality-controlled twin of journey_clinical.cancer_drug_dose_change."""
    df = _qc("clinical_cancer_drug_dose_change", CLINICAL_CANCER_DRUG_DOSE_CHANGE_SELECT)
    return df


@dp.materialized_view(
    name=_n("gold_clinical.cancer_drug_dose_change"),
    table_properties={"quality": "gold"},
    refresh_policy="auto",
)
def gold_clinical_cancer_drug_dose_change():
    """Contract-v2 public twin of clinical_cancer_drug_dose_change; QC support columns remain internal."""
    df = spark.read.table(_n("gold_qc._clinical_cancer_drug_dose_change")).selectExpr(*CLINICAL_CANCER_DRUG_DOSE_CHANGE_SELECT)
    return df


RULES = {
    'clinical_cancer_drug_dose_change': GoldRules(
        table='clinical_cancer_drug_dose_change',
        select=CLINICAL_CANCER_DRUG_DOSE_CHANGE_SELECT,
        mandatory=CLINICAL_CANCER_DRUG_DOSE_CHANGE_MANDATORY_RULES,
        advisory=CLINICAL_CANCER_DRUG_DOSE_CHANGE_ADVISORY_RULES,
        person_scope=CLINICAL_CANCER_DRUG_DOSE_CHANGE_PERSON_SCOPE_RULES,
        lifecycle={'join_keys': ['cancer_drug_dose_change_key'],
         'support_columns': ['identity_status', 'record_status', 'load_batch_id', 'loaded_at']}),
}
_rules = QcBinding(RULES)
_qc = _rules._qc


finalise()


COMMENTS = {'_qc_clinical_cancer_drug_dose_change': {'columns': {'calculated_dose': 'Calculated dose of this version, in '
                                                                         'calculated_dose_unit.',
                                                      'calculated_dose_unit': 'Calculated dose unit.',
                                                      'cancer_drug_administration_key': 'Key of the administration '
                                                                                        'line in '
                                                                                        'clinical_cancer_drug_administration.',
                                                      'cancer_drug_dose_change_key': 'Deterministic SHA-256 key of '
                                                                                     'the dose version (namespace '
                                                                                     'cancer_drug_dose:iqemo, '
                                                                                     'DiaryEntryDrugDoseID).',
                                                      'cancer_treatment_cycle_key': 'Key of the cycle in '
                                                                                    'clinical_cancer_treatment_cycle; '
                                                                                    'NULL when the appointment has '
                                                                                    'no course and cycle.',
                                                      'changed_by_iqemo_user_id': 'iQemo user who set the dose '
                                                                                  '(iQemo user table not landed).',
                                                      'changed_datetime': 'Time the dose was set or changed.',
                                                      'chemotherapy_course_id': 'iQemo course id of the appointment.',
                                                      'current_dose_ind': 'True for the version in force for the '
                                                                          'administration line.',
                                                      'cycle_action_id': 'iQemo cycle action rule id behind the '
                                                                         'change.',
                                                      'diary_entry_drug_dose_id': 'iQemo DiaryEntryDrugDoseID: '
                                                                                  'native id of the dose version; '
                                                                                  'primary-key component.',
                                                      'diary_entry_drug_id': 'iQemo DiaryEntryDrugID of the '
                                                                             'administration line.',
                                                      'diary_entry_id': 'iQemo DiaryEntryID of the treatment '
                                                                        'appointment.',
                                                      'dose_change_reason': 'iQemo dose change reason.',
                                                      'dose_change_reason_id': 'iQemo dose change reason id.',
                                                      'dose_history_text': 'Free-text dose history recorded by '
                                                                           'iQemo.',
                                                      'dose_message': 'Free-text dose message.',
                                                      'drug_source_code': 'iQemo DrugID of the dose version.',
                                                      'final_volume_ml': 'Final volume in ml.',
                                                      'identity_status': 'resolved (person_id set), provisional (an '
                                                                         'MRN or NHS number but no person), '
                                                                         'unresolved.',
                                                      'iqemo_course_id': 'iQemo course id as text; joins '
                                                                         'clinical_cancer_treatment.iqemo_course_id.',
                                                      'iqemo_pathology_result_id': 'iQemo pathology result id behind '
                                                                                   'the change (iQemo '
                                                                                   'PathologyResult is not landed).',
                                                      'loaded_at': 'Bronze processing time '
                                                                   '(map_cancer_drug_dose_change.ADC_UPDT).',
                                                      'manual_change_ind': 'True when changed by hand rather than by '
                                                                           'an iQemo rule.',
                                                      'pathology_test_value': 'Pathology test value behind the '
                                                                              'change.',
                                                      'patient_assessment_item_score_id': 'iQemo patient assessment '
                                                                                          'item score behind the '
                                                                                          'change.',
                                                      'patient_measurement_id': 'iQemo patient measurement (height, '
                                                                                'weight, BSA) behind the dose.',
                                                      'person_id': 'Millennium PERSON_ID from the cancer_pipeline '
                                                                   'iQemo link; NULL when unlinked, ambiguous or '
                                                                   'conflicting.',
                                                      'prescribed_dose': 'Prescribed dose of this version, in '
                                                                         'prescribed_dose_unit.',
                                                      'prescribed_dose_unit': 'Prescribed dose unit.',
                                                      'record_status': 'Always active: deleted and source-removed '
                                                                       'iQemo rows do not reach silver '
                                                                       '(ACTIVE_ROWS_V1).',
                                                      'source_row_id': 'DiaryEntryDrugDoseID as text.',
                                                      'source_table': 'Bronze source table.',
                                                      'source_update_timestamp': 'iQemo DateUpdated of the version, '
                                                                                 'else DateCreated.',
                                                      'subject_id_system': 'Identifier system subject_key was built '
                                                                           'from.',
                                                      'subject_key': 'Deterministic subject key from the strongest '
                                                                     'identifier: person_id, then MRN, then NHS '
                                                                     'number.',
                                                      'toxicity_assessment_item_id': 'iQemo assessment (toxicity) '
                                                                                     'item behind the change.',
                                                      'toxicity_grade': 'Grade of that item behind the change.',
                                                      'treatment_cycle_id': 'iQemo per-course cycle sequence of the '
                                                                            'appointment.',
                                                      'verbal_consent_ind': 'True when verbal consent was recorded '
                                                                            'for the change.'},
                                          'quantity_override': False,
                                          'table': 'Internal quality-controlled twin of '
                                                   'clinical_cancer_drug_dose_change: the research-surface and '
                                                   'person-scope drops of this module, before the public '
                                                   'projection.'},
 'clinical_cancer_drug_dose_change': {'columns': {'calculated_dose': 'Calculated dose of this version, in '
                                                                     'calculated_dose_unit.',
                                                  'calculated_dose_unit': 'Calculated dose unit.',
                                                  'cancer_drug_administration_key': 'Key of the administration line '
                                                                                    'in '
                                                                                    'clinical_cancer_drug_administration.',
                                                  'cancer_drug_dose_change_key': 'Deterministic SHA-256 key of the '
                                                                                 'dose version (namespace '
                                                                                 'cancer_drug_dose:iqemo, '
                                                                                 'DiaryEntryDrugDoseID).',
                                                  'cancer_treatment_cycle_key': 'Key of the cycle in '
                                                                                'clinical_cancer_treatment_cycle; '
                                                                                'NULL when the appointment has no '
                                                                                'course and cycle.',
                                                  'changed_by_iqemo_user_id': 'iQemo user who set the dose (iQemo '
                                                                              'user table not landed).',
                                                  'changed_datetime': 'Time the dose was set or changed.',
                                                  'chemotherapy_course_id': 'iQemo course id of the appointment.',
                                                  'current_dose_ind': 'True for the version in force for the '
                                                                      'administration line.',
                                                  'cycle_action_id': 'iQemo cycle action rule id behind the change.',
                                                  'diary_entry_drug_dose_id': 'iQemo DiaryEntryDrugDoseID: native id '
                                                                              'of the dose version; primary-key '
                                                                              'component.',
                                                  'diary_entry_drug_id': 'iQemo DiaryEntryDrugID of the '
                                                                         'administration line.',
                                                  'diary_entry_id': 'iQemo DiaryEntryID of the treatment '
                                                                    'appointment.',
                                                  'dose_change_reason': 'iQemo dose change reason.',
                                                  'dose_change_reason_id': 'iQemo dose change reason id.',
                                                  'dose_history_text': 'Free-text dose history recorded by iQemo.',
                                                  'dose_message': 'Free-text dose message.',
                                                  'drug_source_code': 'iQemo DrugID of the dose version.',
                                                  'final_volume_ml': 'Final volume in ml.',
                                                  'identity_status': 'resolved (person_id set), provisional (an MRN '
                                                                     'or NHS number but no person), unresolved.',
                                                  'iqemo_course_id': 'iQemo course id as text; joins '
                                                                     'clinical_cancer_treatment.iqemo_course_id.',
                                                  'iqemo_pathology_result_id': 'iQemo pathology result id behind the '
                                                                               'change (iQemo PathologyResult is not '
                                                                               'landed).',
                                                  'loaded_at': 'Bronze processing time '
                                                               '(map_cancer_drug_dose_change.ADC_UPDT).',
                                                  'manual_change_ind': 'True when changed by hand rather than by an '
                                                                       'iQemo rule.',
                                                  'pathology_test_value': 'Pathology test value behind the change.',
                                                  'patient_assessment_item_score_id': 'iQemo patient assessment item '
                                                                                      'score behind the change.',
                                                  'patient_measurement_id': 'iQemo patient measurement (height, '
                                                                            'weight, BSA) behind the dose.',
                                                  'person_id': 'Millennium PERSON_ID from the cancer_pipeline iQemo '
                                                               'link; NULL when unlinked, ambiguous or conflicting.',
                                                  'prescribed_dose': 'Prescribed dose of this version, in '
                                                                     'prescribed_dose_unit.',
                                                  'prescribed_dose_unit': 'Prescribed dose unit.',
                                                  'record_status': 'Always active: deleted and source-removed iQemo '
                                                                   'rows do not reach silver (ACTIVE_ROWS_V1).',
                                                  'source_row_id': 'DiaryEntryDrugDoseID as text.',
                                                  'source_table': 'Bronze source table.',
                                                  'source_update_timestamp': 'iQemo DateUpdated of the version, else '
                                                                             'DateCreated.',
                                                  'subject_id_system': 'Identifier system subject_key was built '
                                                                       'from.',
                                                  'subject_key': 'Deterministic subject key from the strongest '
                                                                 'identifier: person_id, then MRN, then NHS number.',
                                                  'toxicity_assessment_item_id': 'iQemo assessment (toxicity) item '
                                                                                 'behind the change.',
                                                  'toxicity_grade': 'Grade of that item behind the change.',
                                                  'treatment_cycle_id': 'iQemo per-course cycle sequence of the '
                                                                        'appointment.',
                                                  'verbal_consent_ind': 'True when verbal consent was recorded for '
                                                                        'the change.'},
                                      'quantity_override': False,
                                      'table': 'One dose version of an iQemo SACT drug administration line: every '
                                               'dose set or changed, with the reason, whether it is the dose in '
                                               'force, and the toxicity grade, pathology value or measurement behind '
                                               'it. Joins clinical_cancer_drug_administration on '
                                               'cancer_drug_administration_key. Gold: the research surface keeps '
                                               'current rows of resolved persons in scope (rules in this module).'}}
