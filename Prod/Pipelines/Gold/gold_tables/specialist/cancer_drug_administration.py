"""Gold specialist.cancer_drug_administration: 2 dataset(s) (IQEMO_SACT_V1, 2026-11-26).

- datasets: _qc_clinical_cancer_drug_administration, clinical_cancer_drug_administration
- written by ~/work/iqemo_integration_20261126/tools/gen_gold_phase1.py in the shape of
  gold_tables/specialist/cancer_treatment.py (research surface + person scope); edit this file directly from now on.
"""


from gold_core.gold_core import _n, spark
from gold_core.gold_spec import DatasetCollector, GoldRules, QcBinding, activate, finalise


GOLD_SPECS = []
dp = DatasetCollector(GOLD_SPECS)
activate(dp)


# ==== journey_clinical.cancer_drug_administration ====

# Every silver column is published (gold withholds nothing); no column is repaired.
CLINICAL_CANCER_DRUG_ADMINISTRATION_SELECT = ['`cancer_drug_administration_key` AS `cancer_drug_administration_key`',
 '`diary_entry_drug_id` AS `diary_entry_drug_id`',
 '`diary_entry_id` AS `diary_entry_id`',
 '`cancer_treatment_cycle_key` AS `cancer_treatment_cycle_key`',
 '`chemotherapy_course_id` AS `chemotherapy_course_id`',
 '`treatment_cycle_id` AS `treatment_cycle_id`',
 '`iqemo_course_id` AS `iqemo_course_id`',
 '`cycle_day` AS `cycle_day`',
 '`iqemo_episode_id` AS `iqemo_episode_id`',
 '`subject_key` AS `subject_key`',
 '`subject_id_system` AS `subject_id_system`',
 '`person_id` AS `person_id`',
 '`identity_status` AS `identity_status`',
 '`person_link_status` AS `person_link_status`',
 '`scheduled_datetime` AS `scheduled_datetime`',
 '`scheduled_end_datetime` AS `scheduled_end_datetime`',
 '`arrived_datetime` AS `arrived_datetime`',
 '`left_datetime` AS `left_datetime`',
 '`appointment_cancelled_ind` AS `appointment_cancelled_ind`',
 '`appointment_cancelled_datetime` AS `appointment_cancelled_datetime`',
 '`appointment_cancellation_reason` AS `appointment_cancellation_reason`',
 '`administration_status_code` AS `administration_status_code`',
 '`administration_status_display` AS `administration_status_display`',
 '`administered_ind` AS `administered_ind`',
 '`administered_rule_id` AS `administered_rule_id`',
 '`administration_start_datetime` AS `administration_start_datetime`',
 '`administration_end_datetime` AS `administration_end_datetime`',
 '`outcome_recorded_datetime` AS `outcome_recorded_datetime`',
 '`checked_datetime` AS `checked_datetime`',
 '`dispensed_datetime` AS `dispensed_datetime`',
 '`required_datetime` AS `required_datetime`',
 '`drug_source_system` AS `drug_source_system`',
 '`drug_source_code` AS `drug_source_code`',
 '`drug_source_display` AS `drug_source_display`',
 '`drug_vtm_code` AS `drug_vtm_code`',
 '`drug_vpid` AS `drug_vpid`',
 '`drug_apid` AS `drug_apid`',
 '`drug_bnf_code` AS `drug_bnf_code`',
 '`drug_category` AS `drug_category`',
 '`clinical_trial_drug_ind` AS `clinical_trial_drug_ind`',
 '`drug_snomed_code` AS `drug_snomed_code`',
 '`drug_snomed_display` AS `drug_snomed_display`',
 '`drug_omop_concept_id` AS `drug_omop_concept_id`',
 '`drug_omop_concept_code` AS `drug_omop_concept_code`',
 '`drug_omop_concept_name` AS `drug_omop_concept_name`',
 '`drug_map_status` AS `drug_map_status`',
 '`drug_map_rule_id` AS `drug_map_rule_id`',
 '`drug_map_version` AS `drug_map_version`',
 '`drug_map_candidates_json` AS `drug_map_candidates_json`',
 '`prescribed_dose` AS `prescribed_dose`',
 '`prescribed_dose_unit` AS `prescribed_dose_unit`',
 '`calculated_dose` AS `calculated_dose`',
 '`calculated_dose_unit` AS `calculated_dose_unit`',
 '`dose_unit_dmd_code` AS `dose_unit_dmd_code`',
 '`dose_calculation` AS `dose_calculation`',
 '`regimen_dose_cap` AS `regimen_dose_cap`',
 '`dose_changed_ind` AS `dose_changed_ind`',
 '`cycle_event_drug_id` AS `cycle_event_drug_id`',
 '`protocol_cycle_day` AS `protocol_cycle_day`',
 '`protocol_dose` AS `protocol_dose`',
 '`protocol_dose_unit` AS `protocol_dose_unit`',
 '`protocol_dose_cap` AS `protocol_dose_cap`',
 '`amount_given` AS `amount_given`',
 '`volume_given_ml` AS `volume_given_ml`',
 '`total_volume_ml` AS `total_volume_ml`',
 '`infusion_rate` AS `infusion_rate`',
 '`route_display` AS `route_display`',
 '`route_snomed_code` AS `route_snomed_code`',
 '`route_dmd_code` AS `route_dmd_code`',
 '`form_display` AS `form_display`',
 '`frequency_code` AS `frequency_code`',
 '`minimum_duration` AS `minimum_duration`',
 '`maximum_duration` AS `maximum_duration`',
 '`duration_unit` AS `duration_unit`',
 '`duration_hours` AS `duration_hours`',
 '`duration_minutes` AS `duration_minutes`',
 '`quantity` AS `quantity`',
 '`quantity_dispensed` AS `quantity_dispensed`',
 '`not_dispensed_ind` AS `not_dispensed_ind`',
 '`dispensed_vpid` AS `dispensed_vpid`',
 '`dispensed_product_count` AS `dispensed_product_count`',
 '`dispensed_products_json` AS `dispensed_products_json`',
 '`not_given_reason` AS `not_given_reason`',
 '`partial_admin_reason_id` AS `partial_admin_reason_id`',
 '`removal_reason` AS `removal_reason`',
 '`removal_datetime` AS `removal_datetime`',
 '`hold_reason` AS `hold_reason`',
 '`on_hold_reason_text` AS `on_hold_reason_text`',
 '`drug_order` AS `drug_order`',
 '`drug_group` AS `drug_group`',
 '`treatment_stage` AS `treatment_stage`',
 '`pre_chemo_ind` AS `pre_chemo_ind`',
 '`take_out_day` AS `take_out_day`',
 '`time_of_day` AS `time_of_day`',
 '`batch_number` AS `batch_number`',
 '`expiry_date_text` AS `expiry_date_text`',
 '`diluent_batch_number` AS `diluent_batch_number`',
 '`diluent_expiry_date_text` AS `diluent_expiry_date_text`',
 '`comments` AS `comments`',
 '`administration_comment` AS `administration_comment`',
 '`special_instructions` AS `special_instructions`',
 '`drug_line_cancelled_ind` AS `drug_line_cancelled_ind`',
 '`given_by_iqemo_user_id` AS `given_by_iqemo_user_id`',
 '`given_second_iqemo_user_id` AS `given_second_iqemo_user_id`',
 '`checked_by_iqemo_user_id` AS `checked_by_iqemo_user_id`',
 '`prescribed_by_iqemo_user_id` AS `prescribed_by_iqemo_user_id`',
 '`record_status` AS `record_status`',
 '`source_table` AS `source_table`',
 '`source_row_id` AS `source_row_id`',
 '`source_update_timestamp` AS `source_update_timestamp`',
 '`loaded_at` AS `loaded_at`']


CLINICAL_CANCER_DRUG_ADMINISTRATION_MANDATORY_RULES = {
    # The research surface: current rows (record_status = 'active') of a resolved person
    # (identity_status = 'resolved'), as clinical_cancer_treatment. Silver keeps the rest.
    "research_surface": "(identity_status = 'resolved') AND (record_status = 'active')",
}


CLINICAL_CANCER_DRUG_ADMINISTRATION_ADVISORY_RULES = {
    # Count what the research surface removed, one reason each (the drop rule has already removed them).
    "gold.clinical.cancer_drug_administration.identity_status.default_view_resolved": "identity_status = 'resolved'",
    "gold.clinical.cancer_drug_administration.record_status.default_view_active": "record_status = 'active'",
}


# INSR_W3 W3.02 (C0 ruling 1): rows of a spine person with no encounter and no clinical data leave gold;
# silver keeps them. NULL-person and orphan rows pass (_qc_person_in_scope is TRUE).
CLINICAL_CANCER_DRUG_ADMINISTRATION_PERSON_SCOPE_RULES = {
    "gold.clinical.cancer_drug_administration.person_id.person_in_scope": "`_qc_person_in_scope`",
}


@dp.materialized_view(
    name=_n("gold_qc._clinical_cancer_drug_administration"),
    refresh_policy="auto",
)
@dp.expect_all_or_drop(CLINICAL_CANCER_DRUG_ADMINISTRATION_MANDATORY_RULES)
@dp.expect_all(CLINICAL_CANCER_DRUG_ADMINISTRATION_ADVISORY_RULES)
@dp.expect_all_or_drop(CLINICAL_CANCER_DRUG_ADMINISTRATION_PERSON_SCOPE_RULES)
def _gold_qc_clinical_cancer_drug_administration():
    """Quality-controlled twin of journey_clinical.cancer_drug_administration."""
    df = _qc("clinical_cancer_drug_administration", CLINICAL_CANCER_DRUG_ADMINISTRATION_SELECT)
    return df


@dp.materialized_view(
    name=_n("gold_clinical.cancer_drug_administration"),
    table_properties={"quality": "gold"},
    refresh_policy="auto",
)
def gold_clinical_cancer_drug_administration():
    """Contract-v2 public twin of clinical_cancer_drug_administration; QC support columns remain internal."""
    df = spark.read.table(_n("gold_qc._clinical_cancer_drug_administration")).selectExpr(*CLINICAL_CANCER_DRUG_ADMINISTRATION_SELECT)
    return df


RULES = {
    'clinical_cancer_drug_administration': GoldRules(
        table='clinical_cancer_drug_administration',
        select=CLINICAL_CANCER_DRUG_ADMINISTRATION_SELECT,
        mandatory=CLINICAL_CANCER_DRUG_ADMINISTRATION_MANDATORY_RULES,
        advisory=CLINICAL_CANCER_DRUG_ADMINISTRATION_ADVISORY_RULES,
        person_scope=CLINICAL_CANCER_DRUG_ADMINISTRATION_PERSON_SCOPE_RULES,
        lifecycle={'join_keys': ['cancer_drug_administration_key'],
         'support_columns': ['identity_status', 'record_status', 'load_batch_id', 'loaded_at']}),
}
_rules = QcBinding(RULES)
_qc = _rules._qc


finalise()


COMMENTS = {'_qc_clinical_cancer_drug_administration': {'columns': {'administered_ind': 'IQEMO_ADMINISTERED_V1: true for codes '
                                                                             '1, 3, 4, 6 (the drug reached the '
                                                                             'patient, including oral supply); false '
                                                                             'for 0; NULL when not established.',
                                                         'administered_rule_id': 'Rule that set administered_ind.',
                                                         'administration_comment': 'Free-text administration '
                                                                                   'comment.',
                                                         'administration_end_datetime': 'Administration end time; '
                                                                                        'rarely recorded in iQemo.',
                                                         'administration_start_datetime': 'Administration start time '
                                                                                          'recorded on the line.',
                                                         'administration_status_code': 'iQemo administration outcome '
                                                                                       'code: 0 not given, 1 '
                                                                                       'administration commenced, 3 '
                                                                                       'partially administered, 4 '
                                                                                       'supplied to patient, 5 '
                                                                                       'checked, 6 self '
                                                                                       'administered, 7 not in the '
                                                                                       'iQemo lookup; NULL = no '
                                                                                       'outcome recorded.',
                                                         'administration_status_display': 'iQemo description of '
                                                                                          'administration_status_code; '
                                                                                          'NULL for 7 and for no '
                                                                                          'outcome.',
                                                         'amount_given': 'Amount given; rarely recorded.',
                                                         'appointment_cancellation_reason': 'iQemo cancellation '
                                                                                            'reason of the '
                                                                                            'appointment.',
                                                         'appointment_cancelled_datetime': 'Time the appointment was '
                                                                                           'cancelled.',
                                                         'appointment_cancelled_ind': 'True when the appointment was '
                                                                                      'cancelled.',
                                                         'arrived_datetime': 'Time the patient arrived for the '
                                                                             'appointment.',
                                                         'batch_number': 'Product batch number.',
                                                         'calculated_dose': 'Current calculated dose of the line, in '
                                                                            'calculated_dose_unit.',
                                                         'calculated_dose_unit': 'Calculated dose unit (for example '
                                                                                 'mg).',
                                                         'cancer_drug_administration_key': 'Deterministic SHA-256 '
                                                                                           'key of the iQemo '
                                                                                           'administration line '
                                                                                           '(namespace '
                                                                                           'cancer_drug_admin:iqemo, '
                                                                                           'DiaryEntryDrugID).',
                                                         'cancer_treatment_cycle_key': 'Key of the cycle in '
                                                                                       'clinical_cancer_treatment_cycle '
                                                                                       '(same recipe); NULL when the '
                                                                                       'appointment has no course '
                                                                                       'and cycle.',
                                                         'checked_by_iqemo_user_id': 'iQemo user who checked before '
                                                                                     'administration.',
                                                         'checked_datetime': 'Pre-administration check time.',
                                                         'chemotherapy_course_id': 'iQemo course id of the '
                                                                                   'appointment.',
                                                         'clinical_trial_drug_ind': 'iQemo flag: the drug record is '
                                                                                    'a clinical-trial drug.',
                                                         'comments': 'Free-text comments on the line.',
                                                         'cycle_day': 'Day of the cycle on which the appointment '
                                                                      'falls.',
                                                         'cycle_event_drug_id': 'iQemo cycle-template drug the line '
                                                                                'was generated from.',
                                                         'diary_entry_drug_id': 'iQemo DiaryEntryDrugID: native id '
                                                                                'of the administration line; '
                                                                                'primary-key component.',
                                                         'diary_entry_id': 'iQemo DiaryEntryID: the treatment '
                                                                           'appointment the line belongs to.',
                                                         'diluent_batch_number': 'Diluent batch number.',
                                                         'diluent_expiry_date_text': 'Diluent expiry date as '
                                                                                     'recorded.',
                                                         'dispensed_datetime': 'Pharmacy dispensing time.',
                                                         'dispensed_product_count': 'Number of dm+d virtual products '
                                                                                    'prescribed for the line.',
                                                         'dispensed_products_json': 'JSON list of every prescribed '
                                                                                    'product: id, VPID, product '
                                                                                    'name, tablet size, quantity.',
                                                         'dispensed_vpid': 'dm+d VPID of the prescribed product when '
                                                                           'exactly one distinct product is '
                                                                           'recorded.',
                                                         'dose_calculation': 'iQemo dose calculation basis (for '
                                                                             'example per m2, per kg, flat).',
                                                         'dose_changed_ind': 'True when the dose changed; every '
                                                                             'version is in '
                                                                             'clinical_cancer_drug_dose_change.',
                                                         'dose_unit_dmd_code': 'dm+d unit of measure code of the '
                                                                               'dose unit.',
                                                         'drug_apid': 'dm+d actual product id on the iQemo drug '
                                                                      'record.',
                                                         'drug_bnf_code': 'BNF code on the iQemo drug record.',
                                                         'drug_category': 'iQemo drug category.',
                                                         'drug_group': 'iQemo drug group number on the appointment.',
                                                         'drug_line_cancelled_ind': 'True when the drug line itself '
                                                                                    'was cancelled.',
                                                         'drug_map_candidates_json': 'MULTI_INGREDIENT only: JSON '
                                                                                     'list of the standard concepts '
                                                                                     'the VTM maps to.',
                                                         'drug_map_rule_id': 'Rule that produced the concept: '
                                                                             'IQEMO_VTM_SNOMED_MAPS_TO_V1 or '
                                                                             'IQEMO_DRUG_NAME_TERM_MAP_V1.',
                                                         'drug_map_status': 'VTM_MAPS_TO, MULTI_INGREDIENT, '
                                                                            'TERM_MAP_EXACT_NAME, '
                                                                            'TERM_MAP_EXACT_SYNONYM, '
                                                                            'TERM_MAP_OVERRIDE, COMBINATION_NAME or '
                                                                            'UNMAPPED.',
                                                         'drug_map_version': 'Version of the drug coding rules.',
                                                         'drug_omop_concept_code': 'Concept code of '
                                                                                   'drug_omop_concept_id.',
                                                         'drug_omop_concept_id': 'OMOP standard drug concept '
                                                                                 '(IQEMO_DRUG_CODING_V1); NULL when '
                                                                                 'unmapped, a combination or '
                                                                                 'multi-ingredient.',
                                                         'drug_omop_concept_name': 'Concept name of '
                                                                                   'drug_omop_concept_id.',
                                                         'drug_order': 'Order of the drug on the appointment.',
                                                         'drug_snomed_code': 'SNOMED CT id of the drug (the VTMID '
                                                                             'when it is a numeric SNOMED id); NULL '
                                                                             'for local codes.',
                                                         'drug_snomed_display': 'UK name of drug_snomed_code (dm+d '
                                                                                'VTM name, else SNOMED concept '
                                                                                'name).',
                                                         'drug_source_code': 'iQemo DrugID.',
                                                         'drug_source_display': 'iQemo drug name, verbatim (may '
                                                                                'include a brand in brackets).',
                                                         'drug_source_system': 'Coding system of drug_source_code '
                                                                               '(iQemo drug record id).',
                                                         'drug_vpid': 'dm+d virtual product id on the iQemo drug '
                                                                      'record.',
                                                         'drug_vtm_code': 'iQemo VTMID, verbatim: a dm+d virtual '
                                                                          'therapeutic moiety, or a local code for '
                                                                          'trial and local drugs.',
                                                         'duration_hours': 'Scheduled administration hours.',
                                                         'duration_minutes': 'Scheduled administration minutes.',
                                                         'duration_unit': 'iQemo duration unit.',
                                                         'expiry_date_text': 'Product expiry date as recorded (free '
                                                                             'text in iQemo).',
                                                         'form_display': 'iQemo drug form.',
                                                         'frequency_code': 'iQemo frequency code.',
                                                         'given_by_iqemo_user_id': 'iQemo user who recorded the '
                                                                                   'outcome (iQemo user table not '
                                                                                   'landed).',
                                                         'given_second_iqemo_user_id': 'Second iQemo user on the '
                                                                                       'outcome.',
                                                         'hold_reason': 'iQemo reason the drug was put on hold.',
                                                         'identity_status': 'resolved (person_id set), provisional '
                                                                            '(an MRN or NHS number but no person), '
                                                                            'unresolved.',
                                                         'infusion_rate': 'Infusion rate.',
                                                         'iqemo_course_id': 'iQemo course id as text; joins '
                                                                            'clinical_cancer_treatment.iqemo_course_id.',
                                                         'iqemo_episode_id': 'iQemo episode (diagnosis episode) of '
                                                                             'the appointment.',
                                                         'left_datetime': 'Time the patient left the appointment.',
                                                         'loaded_at': 'Bronze processing time '
                                                                      '(map_cancer_drug_administration.ADC_UPDT).',
                                                         'maximum_duration': 'Maximum administration duration, in '
                                                                             'duration_unit.',
                                                         'minimum_duration': 'Minimum administration duration, in '
                                                                             'duration_unit.',
                                                         'not_dispensed_ind': 'iQemo flag: not dispensed.',
                                                         'not_given_reason': 'iQemo reason the drug was not given.',
                                                         'on_hold_reason_text': 'Free-text on-hold reason.',
                                                         'outcome_recorded_datetime': 'Time the administration '
                                                                                      'outcome was recorded.',
                                                         'partial_admin_reason_id': 'iQemo partial-administration '
                                                                                    'reason id (no matching '
                                                                                    'description in the landed '
                                                                                    'lookup).',
                                                         'person_id': 'Millennium PERSON_ID from the cancer_pipeline '
                                                                      'iQemo link; NULL when unlinked, ambiguous or '
                                                                      'conflicting.',
                                                         'person_link_status': 'Bronze link outcome: LINKED_BOTH, '
                                                                               'LINKED_MRN, LINKED_NHS, CONFLICT, '
                                                                               'AMBIGUOUS, UNLINKED.',
                                                         'pre_chemo_ind': 'iQemo flag: pre-chemotherapy drug.',
                                                         'prescribed_by_iqemo_user_id': 'iQemo user who prescribed '
                                                                                        'the line.',
                                                         'prescribed_dose': 'Current prescribed dose of the line, in '
                                                                            'prescribed_dose_unit.',
                                                         'prescribed_dose_unit': 'Prescribed dose unit (for example '
                                                                                 'mg/m2).',
                                                         'protocol_cycle_day': 'Cycle day of the template event.',
                                                         'protocol_dose': 'Protocol dose of the template drug, in '
                                                                          'protocol_dose_unit.',
                                                         'protocol_dose_cap': 'Dose cap on the template drug.',
                                                         'protocol_dose_unit': 'Prescribed unit of the protocol '
                                                                               'dose.',
                                                         'quantity': 'Quantity on the line.',
                                                         'quantity_dispensed': 'Quantity dispensed.',
                                                         'record_status': 'Always active: deleted and source-removed '
                                                                          'iQemo rows do not reach silver '
                                                                          '(ACTIVE_ROWS_V1).',
                                                         'regimen_dose_cap': 'Regimen dose cap on the line.',
                                                         'removal_datetime': 'Time the drug was removed.',
                                                         'removal_reason': 'iQemo reason the drug was removed from '
                                                                           'the appointment.',
                                                         'required_datetime': 'Date the drug is required.',
                                                         'route_display': 'iQemo route name.',
                                                         'route_dmd_code': 'dm+d route code on the iQemo route '
                                                                           'record.',
                                                         'route_snomed_code': 'SNOMED CT route of administration: the code on the iQemo route record when it has one, else the IQEMO_SNOMED_MAP_V1 Opus-verified mapping of the route (3_lookup.omop.iqemo_route_snomed_map; provenance in bronze map_cancer_drug_administration ROUTE_MAP_*).',
                                                         'scheduled_datetime': 'Scheduled start of the treatment '
                                                                               'appointment; future bookings '
                                                                               'included.',
                                                         'scheduled_end_datetime': 'Scheduled end of the treatment '
                                                                                   'appointment.',
                                                         'source_row_id': 'DiaryEntryDrugID as text.',
                                                         'source_table': 'Bronze source table.',
                                                         'source_update_timestamp': 'iQemo DateUpdated of the line, '
                                                                                    'else DateCreated.',
                                                         'special_instructions': 'Free-text special instructions.',
                                                         'subject_id_system': 'Identifier system subject_key was '
                                                                              'built from.',
                                                         'subject_key': 'Deterministic subject key from the '
                                                                        'strongest identifier: person_id, then MRN, '
                                                                        'then NHS number.',
                                                         'take_out_day': 'Take-home day number.',
                                                         'time_of_day': 'Time of day the drug is scheduled.',
                                                         'total_volume_ml': 'Total volume of the prepared product in '
                                                                            'ml.',
                                                         'treatment_cycle_id': 'iQemo per-course cycle sequence of '
                                                                               'the appointment.',
                                                         'treatment_stage': 'iQemo treatment stage code of the line.',
                                                         'volume_given_ml': 'Volume given in ml.'},
                                             'quantity_override': False,
                                             'table': 'Internal quality-controlled twin of '
                                                      'clinical_cancer_drug_administration: the research-surface and '
                                                      'person-scope drops of this module, before the public '
                                                      'projection.'},
 'clinical_cancer_drug_administration': {'columns': {'administered_ind': 'IQEMO_ADMINISTERED_V1: true for codes 1, '
                                                                         '3, 4, 6 (the drug reached the patient, '
                                                                         'including oral supply); false for 0; NULL '
                                                                         'when not established.',
                                                     'administered_rule_id': 'Rule that set administered_ind.',
                                                     'administration_comment': 'Free-text administration comment.',
                                                     'administration_end_datetime': 'Administration end time; rarely '
                                                                                    'recorded in iQemo.',
                                                     'administration_start_datetime': 'Administration start time '
                                                                                      'recorded on the line.',
                                                     'administration_status_code': 'iQemo administration outcome '
                                                                                   'code: 0 not given, 1 '
                                                                                   'administration commenced, 3 '
                                                                                   'partially administered, 4 '
                                                                                   'supplied to patient, 5 checked, '
                                                                                   '6 self administered, 7 not in '
                                                                                   'the iQemo lookup; NULL = no '
                                                                                   'outcome recorded.',
                                                     'administration_status_display': 'iQemo description of '
                                                                                      'administration_status_code; '
                                                                                      'NULL for 7 and for no '
                                                                                      'outcome.',
                                                     'amount_given': 'Amount given; rarely recorded.',
                                                     'appointment_cancellation_reason': 'iQemo cancellation reason '
                                                                                        'of the appointment.',
                                                     'appointment_cancelled_datetime': 'Time the appointment was '
                                                                                       'cancelled.',
                                                     'appointment_cancelled_ind': 'True when the appointment was '
                                                                                  'cancelled.',
                                                     'arrived_datetime': 'Time the patient arrived for the '
                                                                         'appointment.',
                                                     'batch_number': 'Product batch number.',
                                                     'calculated_dose': 'Current calculated dose of the line, in '
                                                                        'calculated_dose_unit.',
                                                     'calculated_dose_unit': 'Calculated dose unit (for example mg).',
                                                     'cancer_drug_administration_key': 'Deterministic SHA-256 key of '
                                                                                       'the iQemo administration '
                                                                                       'line (namespace '
                                                                                       'cancer_drug_admin:iqemo, '
                                                                                       'DiaryEntryDrugID).',
                                                     'cancer_treatment_cycle_key': 'Key of the cycle in '
                                                                                   'clinical_cancer_treatment_cycle '
                                                                                   '(same recipe); NULL when the '
                                                                                   'appointment has no course and '
                                                                                   'cycle.',
                                                     'checked_by_iqemo_user_id': 'iQemo user who checked before '
                                                                                 'administration.',
                                                     'checked_datetime': 'Pre-administration check time.',
                                                     'chemotherapy_course_id': 'iQemo course id of the appointment.',
                                                     'clinical_trial_drug_ind': 'iQemo flag: the drug record is a '
                                                                                'clinical-trial drug.',
                                                     'comments': 'Free-text comments on the line.',
                                                     'cycle_day': 'Day of the cycle on which the appointment falls.',
                                                     'cycle_event_drug_id': 'iQemo cycle-template drug the line was '
                                                                            'generated from.',
                                                     'diary_entry_drug_id': 'iQemo DiaryEntryDrugID: native id of '
                                                                            'the administration line; primary-key '
                                                                            'component.',
                                                     'diary_entry_id': 'iQemo DiaryEntryID: the treatment '
                                                                       'appointment the line belongs to.',
                                                     'diluent_batch_number': 'Diluent batch number.',
                                                     'diluent_expiry_date_text': 'Diluent expiry date as recorded.',
                                                     'dispensed_datetime': 'Pharmacy dispensing time.',
                                                     'dispensed_product_count': 'Number of dm+d virtual products '
                                                                                'prescribed for the line.',
                                                     'dispensed_products_json': 'JSON list of every prescribed '
                                                                                'product: id, VPID, product name, '
                                                                                'tablet size, quantity.',
                                                     'dispensed_vpid': 'dm+d VPID of the prescribed product when '
                                                                       'exactly one distinct product is recorded.',
                                                     'dose_calculation': 'iQemo dose calculation basis (for example '
                                                                         'per m2, per kg, flat).',
                                                     'dose_changed_ind': 'True when the dose changed; every version '
                                                                         'is in clinical_cancer_drug_dose_change.',
                                                     'dose_unit_dmd_code': 'dm+d unit of measure code of the dose '
                                                                           'unit.',
                                                     'drug_apid': 'dm+d actual product id on the iQemo drug record.',
                                                     'drug_bnf_code': 'BNF code on the iQemo drug record.',
                                                     'drug_category': 'iQemo drug category.',
                                                     'drug_group': 'iQemo drug group number on the appointment.',
                                                     'drug_line_cancelled_ind': 'True when the drug line itself was '
                                                                                'cancelled.',
                                                     'drug_map_candidates_json': 'MULTI_INGREDIENT only: JSON list '
                                                                                 'of the standard concepts the VTM '
                                                                                 'maps to.',
                                                     'drug_map_rule_id': 'Rule that produced the concept: '
                                                                         'IQEMO_VTM_SNOMED_MAPS_TO_V1 or '
                                                                         'IQEMO_DRUG_NAME_TERM_MAP_V1.',
                                                     'drug_map_status': 'VTM_MAPS_TO, MULTI_INGREDIENT, '
                                                                        'TERM_MAP_EXACT_NAME, '
                                                                        'TERM_MAP_EXACT_SYNONYM, TERM_MAP_OVERRIDE, '
                                                                        'COMBINATION_NAME or UNMAPPED.',
                                                     'drug_map_version': 'Version of the drug coding rules.',
                                                     'drug_omop_concept_code': 'Concept code of '
                                                                               'drug_omop_concept_id.',
                                                     'drug_omop_concept_id': 'OMOP standard drug concept '
                                                                             '(IQEMO_DRUG_CODING_V1); NULL when '
                                                                             'unmapped, a combination or '
                                                                             'multi-ingredient.',
                                                     'drug_omop_concept_name': 'Concept name of '
                                                                               'drug_omop_concept_id.',
                                                     'drug_order': 'Order of the drug on the appointment.',
                                                     'drug_snomed_code': 'SNOMED CT id of the drug (the VTMID when '
                                                                         'it is a numeric SNOMED id); NULL for local '
                                                                         'codes.',
                                                     'drug_snomed_display': 'UK name of drug_snomed_code (dm+d VTM '
                                                                            'name, else SNOMED concept name).',
                                                     'drug_source_code': 'iQemo DrugID.',
                                                     'drug_source_display': 'iQemo drug name, verbatim (may include '
                                                                            'a brand in brackets).',
                                                     'drug_source_system': 'Coding system of drug_source_code (iQemo '
                                                                           'drug record id).',
                                                     'drug_vpid': 'dm+d virtual product id on the iQemo drug record.',
                                                     'drug_vtm_code': 'iQemo VTMID, verbatim: a dm+d virtual '
                                                                      'therapeutic moiety, or a local code for trial '
                                                                      'and local drugs.',
                                                     'duration_hours': 'Scheduled administration hours.',
                                                     'duration_minutes': 'Scheduled administration minutes.',
                                                     'duration_unit': 'iQemo duration unit.',
                                                     'expiry_date_text': 'Product expiry date as recorded (free text '
                                                                         'in iQemo).',
                                                     'form_display': 'iQemo drug form.',
                                                     'frequency_code': 'iQemo frequency code.',
                                                     'given_by_iqemo_user_id': 'iQemo user who recorded the outcome '
                                                                               '(iQemo user table not landed).',
                                                     'given_second_iqemo_user_id': 'Second iQemo user on the '
                                                                                   'outcome.',
                                                     'hold_reason': 'iQemo reason the drug was put on hold.',
                                                     'identity_status': 'resolved (person_id set), provisional (an '
                                                                        'MRN or NHS number but no person), '
                                                                        'unresolved.',
                                                     'infusion_rate': 'Infusion rate.',
                                                     'iqemo_course_id': 'iQemo course id as text; joins '
                                                                        'clinical_cancer_treatment.iqemo_course_id.',
                                                     'iqemo_episode_id': 'iQemo episode (diagnosis episode) of the '
                                                                         'appointment.',
                                                     'left_datetime': 'Time the patient left the appointment.',
                                                     'loaded_at': 'Bronze processing time '
                                                                  '(map_cancer_drug_administration.ADC_UPDT).',
                                                     'maximum_duration': 'Maximum administration duration, in '
                                                                         'duration_unit.',
                                                     'minimum_duration': 'Minimum administration duration, in '
                                                                         'duration_unit.',
                                                     'not_dispensed_ind': 'iQemo flag: not dispensed.',
                                                     'not_given_reason': 'iQemo reason the drug was not given.',
                                                     'on_hold_reason_text': 'Free-text on-hold reason.',
                                                     'outcome_recorded_datetime': 'Time the administration outcome '
                                                                                  'was recorded.',
                                                     'partial_admin_reason_id': 'iQemo partial-administration reason '
                                                                                'id (no matching description in the '
                                                                                'landed lookup).',
                                                     'person_id': 'Millennium PERSON_ID from the cancer_pipeline '
                                                                  'iQemo link; NULL when unlinked, ambiguous or '
                                                                  'conflicting.',
                                                     'person_link_status': 'Bronze link outcome: LINKED_BOTH, '
                                                                           'LINKED_MRN, LINKED_NHS, CONFLICT, '
                                                                           'AMBIGUOUS, UNLINKED.',
                                                     'pre_chemo_ind': 'iQemo flag: pre-chemotherapy drug.',
                                                     'prescribed_by_iqemo_user_id': 'iQemo user who prescribed the '
                                                                                    'line.',
                                                     'prescribed_dose': 'Current prescribed dose of the line, in '
                                                                        'prescribed_dose_unit.',
                                                     'prescribed_dose_unit': 'Prescribed dose unit (for example '
                                                                             'mg/m2).',
                                                     'protocol_cycle_day': 'Cycle day of the template event.',
                                                     'protocol_dose': 'Protocol dose of the template drug, in '
                                                                      'protocol_dose_unit.',
                                                     'protocol_dose_cap': 'Dose cap on the template drug.',
                                                     'protocol_dose_unit': 'Prescribed unit of the protocol dose.',
                                                     'quantity': 'Quantity on the line.',
                                                     'quantity_dispensed': 'Quantity dispensed.',
                                                     'record_status': 'Always active: deleted and source-removed '
                                                                      'iQemo rows do not reach silver '
                                                                      '(ACTIVE_ROWS_V1).',
                                                     'regimen_dose_cap': 'Regimen dose cap on the line.',
                                                     'removal_datetime': 'Time the drug was removed.',
                                                     'removal_reason': 'iQemo reason the drug was removed from the '
                                                                       'appointment.',
                                                     'required_datetime': 'Date the drug is required.',
                                                     'route_display': 'iQemo route name.',
                                                     'route_dmd_code': 'dm+d route code on the iQemo route record.',
                                                     'route_snomed_code': 'SNOMED CT route of administration: the code on the iQemo route record when it has one, else the IQEMO_SNOMED_MAP_V1 Opus-verified mapping of the route (3_lookup.omop.iqemo_route_snomed_map; provenance in bronze map_cancer_drug_administration ROUTE_MAP_*).',
                                                     'scheduled_datetime': 'Scheduled start of the treatment '
                                                                           'appointment; future bookings included.',
                                                     'scheduled_end_datetime': 'Scheduled end of the treatment '
                                                                               'appointment.',
                                                     'source_row_id': 'DiaryEntryDrugID as text.',
                                                     'source_table': 'Bronze source table.',
                                                     'source_update_timestamp': 'iQemo DateUpdated of the line, else '
                                                                                'DateCreated.',
                                                     'special_instructions': 'Free-text special instructions.',
                                                     'subject_id_system': 'Identifier system subject_key was built '
                                                                          'from.',
                                                     'subject_key': 'Deterministic subject key from the strongest '
                                                                    'identifier: person_id, then MRN, then NHS '
                                                                    'number.',
                                                     'take_out_day': 'Take-home day number.',
                                                     'time_of_day': 'Time of day the drug is scheduled.',
                                                     'total_volume_ml': 'Total volume of the prepared product in ml.',
                                                     'treatment_cycle_id': 'iQemo per-course cycle sequence of the '
                                                                           'appointment.',
                                                     'treatment_stage': 'iQemo treatment stage code of the line.',
                                                     'volume_given_ml': 'Volume given in ml.'},
                                         'quantity_override': False,
                                         'table': 'One iQemo SACT drug administration line: a drug on a treatment '
                                                  'appointment, with its outcome, dose (current, calculated and '
                                                  'protocol), route, timing, dispensed dm+d product and SNOMED/OMOP '
                                                  'drug coding. Every outcome is kept; administered_ind marks the '
                                                  'drug reaching the patient. Joins clinical_cancer_treatment_cycle '
                                                  'on cancer_treatment_cycle_key and clinical_cancer_treatment on '
                                                  'iqemo_course_id. Gold: the research surface keeps current rows of '
                                                  'resolved persons in scope (rules in this module).'}}
