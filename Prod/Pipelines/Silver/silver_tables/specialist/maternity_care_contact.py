"""Silver specialist.maternity_care_contact: 2 dataset(s).

- datasets: clinical_maternity_care_contact, _clinical_maternity_care_contact_metadata
- moved verbatim from: 3_silver_specialist_care:7888, 3_silver_specialist_care:7936, 3_silver_specialist_care:7981, 3_silver_specialist_care:8035, 3_silver_specialist_care:8040, 3_silver_specialist_care:8052

Generated once by INSR R3 (release INSR_20261029); edit this file directly from now on.
"""


from silver_core.journey_core import _n
from silver_tables._common.journey import _maternity_care_contact_canonical


from silver_core.table_spec import (CrossQc, CrossQcBinding, TableCollector, ValuePolicy,
                                    ValuePolicyBinding, activate, finalise)

SPECS = []
COLLECT = TableCollector(SPECS)
activate(COLLECT)
materialized_view = COLLECT.materialized_view
dp = COLLECT


# Clinical / maternity care contact

# contract v2: retain the full canonical shape for internal reuse.
MATERNITY_CONTACT_SOURCE_COLUMNS = [
    "patient_event_key",
    "subject_key",
    "subject_id_system",
    "person_id",
    "identity_status",
    "encounter_id",
    "event_datetime",
    "event_end_datetime",
    "event_datetime_local",
    "event_end_datetime_local",
    "source_coding_system",
    "source_code",
    "source_display",
    "care_contact_id",
    "attend_code",
    "consult_type",
    "contact_subject",
    "medium",
    "duration",
    "admin_category",
    "gp_therapy_ind",
    "cancel_datetime",
    "cancel_reason",
    "replacement_offer_datetime",
    "replacement_appointment_datetime",
    "organization_id",
    "site_id",
    "location_code",
    "pregnancy_id",
    "journey_pregnancy_key",
    "source_link_status",
    "pregnancy_orphan_ind",
    "spine_person_mismatch_ind",
    "record_status",
    "record_status_effective_from",
    "record_status_effective_to",
    "confidentiality_code",
    "vip_ind",
    "withheld_identity_ind",
    "fact_category",
    "source_feed",
    "load_batch_id",
    "source_update_timestamp",
    "loaded_at",
]


# contract v2: the researcher-facing parent excludes lifecycle, QC and retired fields.
MATERNITY_CONTACT_PUBLIC_COLUMNS = [
    'patient_event_key',
    'subject_key',
    'subject_id_system',
    'person_id',
    'encounter_id',
    'event_datetime',
    'event_end_datetime',
    'event_datetime_local',
    'event_end_datetime_local',
    'source_coding_system',
    'source_code',
    'source_display',
    'care_contact_id',
    'attend_code',
    'consult_type',
    'contact_subject',
    'medium',
    'duration',
    'admin_category',
    'gp_therapy_ind',
    'cancel_datetime',
    'cancel_reason',
    'replacement_offer_datetime',
    'replacement_appointment_datetime',
    'organization_id',
    'site_id',
    'location_code',
    'pregnancy_id',
    'journey_pregnancy_key',
    'source_link_status',
    'pregnancy_orphan_ind',
    'spine_person_mismatch_ind',
    'confidentiality_code',
    'vip_ind',
    'withheld_identity_ind',
    'fact_category',
    'source_feed',
    'record_status',
    'record_status_effective_from',
    'record_status_effective_to',
    'source_update_timestamp',
    'loaded_at',
]


MATERNITY_CONTACT_LIFECYCLE_COLUMNS = [
    'patient_event_key',
    'care_contact_id',
    'pregnancy_id',
    'identity_status',
    'load_batch_id',
]


# contract v2: one canonical DataFrame feeds the research table and any internal metadata projection.
def _lifecycle_source_maternity_care_contact():
    # Assemble maternity care contact rows with lifecycle and source evidence for the public
    # product and its internal metadata.
    return _maternity_care_contact_canonical().select(*MATERNITY_CONTACT_SOURCE_COLUMNS)


@materialized_view(
    name=_n("journey_clinical.maternity_care_contact"),
    table_properties={"delta.dataSkippingStatsColumns": "person_id,event_datetime"},
    cluster_by=["person_id", "event_datetime"], refresh_policy="auto",
)
def maternity_care_contact():
    # Build the declared dataset: One MSDS maternity care contact with pregnancy-spine identity
    # recovery.
    return _lifecycle_source_maternity_care_contact().select(*MATERNITY_CONTACT_PUBLIC_COLUMNS)


@materialized_view(
    name=_n('journey_clinical._maternity_care_contact_metadata'),
    refresh_policy="auto",
)
def maternity_care_contact_lifecycle():
    # Build the declared dataset: Internal quality and batch metadata for
    # clinical_maternity_care_contact; same row grain as the research table. Join keys:
    # patient_event_key, care_contact_id, pregnancy_id.
    return (_lifecycle_source_maternity_care_contact()).select(*MATERNITY_CONTACT_LIFECYCLE_COLUMNS)


VALUE_POLICIES = {}


WRAP_POLICY = frozenset()


finalise(SPECS, VALUE_POLICIES, WRAP_POLICY)


COMMENTS = {'_clinical_maternity_care_contact_metadata': {'columns': {'activity_date': 'Primary-key component carried '
                                                                            'unchanged from the public '
                                                                            'parent; combine it with the '
                                                                            "companion's other key columns "
                                                                            'when joining.',
                                                           'activity_record_id': 'Native source identifier '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'admission_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                           'allergy_instance_id': 'Native source identifier '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                           'aria_dx_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'aria_pt_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'artifact_link_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'birth_row_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'bloodtrack_transaction_key': 'Deterministic v2 '
                                                                                         'key carried '
                                                                                         'unchanged from the '
                                                                                         'public parent; '
                                                                                         'joins one '
                                                                                         'lifecycle row to '
                                                                                         'that research row.',
                                                           'cancer_treatment_cycle_key': 'Deterministic v2 '
                                                                                         'key carried '
                                                                                         'unchanged from the '
                                                                                         'public parent; '
                                                                                         'joins one '
                                                                                         'lifecycle row to '
                                                                                         'that research row.',
                                                           'care_contact_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'care_participation_key': 'Deterministic v2 key '
                                                                                     'carried unchanged from '
                                                                                     'the public parent; '
                                                                                     'joins one lifecycle '
                                                                                     'row to that research '
                                                                                     'row.',
                                                           'cds_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                           'chemotherapy_course_id': 'Native source '
                                                                                     'identifier carried '
                                                                                     'unchanged from the '
                                                                                     'public parent; joins '
                                                                                     'one lifecycle row to '
                                                                                     'that research row.',
                                                           'community_care_activity_key': 'Deterministic v2 '
                                                                                          'key carried '
                                                                                          'unchanged from '
                                                                                          'the public '
                                                                                          'parent; joins one '
                                                                                          'lifecycle row to '
                                                                                          'that research '
                                                                                          'row.',
                                                           'community_care_contact_key': 'Deterministic v2 '
                                                                                         'key carried '
                                                                                         'unchanged from the '
                                                                                         'public parent; '
                                                                                         'joins one '
                                                                                         'lifecycle row to '
                                                                                         'that research row.',
                                                           'concept_map_key': 'Deterministic v2 key carried '
                                                                              'unchanged from the public '
                                                                              'parent; joins one lifecycle '
                                                                              'row to that research row.',
                                                           'cost_line_item_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'dcp_forms_activity_id': 'Native source '
                                                                                    'identifier carried '
                                                                                    'unchanged from the '
                                                                                    'public parent; joins '
                                                                                    'one lifecycle row to '
                                                                                    'that research row.',
                                                           'device_mapping_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'diagnosis_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'dicom_path': 'Primary-key component carried '
                                                                         'unchanged from the public parent; '
                                                                         "combine it with the companion's "
                                                                         'other key columns when joining.',
                                                           'doc_response_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                           'elective_access_procedure_key': 'Deterministic '
                                                                                            'v2 key carried '
                                                                                            'unchanged from '
                                                                                            'the public '
                                                                                            'parent; joins '
                                                                                            'one lifecycle '
                                                                                            'row to that '
                                                                                            'research row.',
                                                           'encounter_attribute_key': 'Deterministic v2 key '
                                                                                      'carried unchanged '
                                                                                      'from the public '
                                                                                      'parent; joins one '
                                                                                      'lifecycle row to that '
                                                                                      'research row.',
                                                           'encounter_bounds_key': 'Deterministic v2 key '
                                                                                   'carried unchanged from '
                                                                                   'the public parent; joins '
                                                                                   'one lifecycle row to '
                                                                                   'that research row.',
                                                           'encounter_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'encounter_id_resolved': 'True when encounter_id '
                                                                                    'is null or resolves to '
                                                                                    'the governed encounter '
                                                                                    'spine; false records '
                                                                                    'unresolved linkage '
                                                                                    'without dropping the '
                                                                                    'row.',
                                                           'encounter_identifier_key': 'Deterministic v2 key '
                                                                                       'carried unchanged '
                                                                                       'from the public '
                                                                                       'parent; joins one '
                                                                                       'lifecycle row to '
                                                                                       'that research row.',
                                                           'encounter_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                           'endobase_exam_id': 'Native source identifier '
                                                                               'carried unchanged from the '
                                                                               'public parent; joins one '
                                                                               'lifecycle row to that '
                                                                               'research row.',
                                                           'endobase_exam_term_id': 'Native source '
                                                                                    'identifier carried '
                                                                                    'unchanged from the '
                                                                                    'public parent; joins '
                                                                                    'one lifecycle row to '
                                                                                    'that research row.',
                                                           'entity_id': 'Native source identifier carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                           'entry_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                           'episode_encounter_key': 'Deterministic v2 key '
                                                                                    'carried unchanged from '
                                                                                    'the public parent; '
                                                                                    'joins one lifecycle row '
                                                                                    'to that research row.',
                                                           'episode_encounter_reltn_id': 'Native source '
                                                                                         'identifier carried '
                                                                                         'unchanged from the '
                                                                                         'public parent; '
                                                                                         'joins one '
                                                                                         'lifecycle row to '
                                                                                         'that research row.',
                                                           'episode_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'episode_id_resolved': 'True when episode_id is '
                                                                                  'null or resolves to the '
                                                                                  'governed episode spine; '
                                                                                  'false records unresolved '
                                                                                  'linkage without dropping '
                                                                                  'the row.',
                                                           'episode_key': 'Deterministic v2 key carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                           'event_after_death_30d': 'True when the event '
                                                                                    'timestamp is more than '
                                                                                    '30 days after the '
                                                                                    "resolved person's death "
                                                                                    'timestamp; silver '
                                                                                    'records the doubt and '
                                                                                    'does not filter the '
                                                                                    'row.',
                                                           'event_before_birth': 'True when the event '
                                                                                 'timestamp precedes the '
                                                                                 "resolved person's birth "
                                                                                 'timestamp; silver records '
                                                                                 'the doubt and does not '
                                                                                 'filter the row.',
                                                           'event_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                           'extract_cd': 'Primary-key component carried '
                                                                         'unchanged from the public parent; '
                                                                         "combine it with the companion's "
                                                                         'other key columns when joining.',
                                                           'fhx_activity_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'gene_tested_row_key': 'Deterministic v2 key '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                           'genetic_result_id': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'genetic_test_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'homecare_request_item_id': 'Native source '
                                                                                       'identifier carried '
                                                                                       'unchanged from the '
                                                                                       'public parent; joins '
                                                                                       'one lifecycle row to '
                                                                                       'that research row.',
                                                           'identity_status': 'Subject identity resolution '
                                                                              'state recorded by the silver '
                                                                              'canonical query.',
                                                           'implant_event_id': 'Native source identifier '
                                                                               'carried unchanged from the '
                                                                               'public parent; joins one '
                                                                               'lifecycle row to that '
                                                                               'research row.',
                                                           'implant_sequence': 'Primary-key component '
                                                                               'carried unchanged from the '
                                                                               'public parent; combine it '
                                                                               "with the companion's other "
                                                                               'key columns when joining.',
                                                           'indication_id': 'Native source identifier '
                                                                            'carried unchanged from the '
                                                                            'public parent; joins one '
                                                                            'lifecycle row to that research '
                                                                            'row.',
                                                           'is_illogical': 'Source RTT chronology flag '
                                                                           'indicating an illogical activity '
                                                                           'sequence; retained for the gold '
                                                                           'drop rule.',
                                                           'journey_key': 'Deterministic v2 key carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                           'journey_link_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                           'journey_participant_key': 'Deterministic v2 key '
                                                                                      'carried unchanged '
                                                                                      'from the public '
                                                                                      'parent; joins one '
                                                                                      'lifecycle row to that '
                                                                                      'research row.',
                                                           'labour_delivery_id': 'Native source identifier '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'load_batch_id': 'Deterministic batch token '
                                                                            "derived from the source row's "
                                                                            'bronze load timestamp.',
                                                           'loaded_at': 'Latest bronze load timestamp '
                                                                        'contributing to the public row; '
                                                                        "never the lifecycle pipeline's "
                                                                        'wall-clock time.',
                                                           'location_code': 'Primary-key component carried '
                                                                            'unchanged from the public '
                                                                            'parent; combine it with the '
                                                                            "companion's other key columns "
                                                                            'when joining.',
                                                           'location_key': 'Deterministic v2 key carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'location_stay_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'mc_device_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'microbiology_isolate_id': 'Native source '
                                                                                      'identifier carried '
                                                                                      'unchanged from the '
                                                                                      'public parent; joins '
                                                                                      'one lifecycle row to '
                                                                                      'that research row.',
                                                           'order_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                           'organization_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'organization_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                           'pacs_examination_id': 'Native source identifier '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                           'pacs_report_id': 'Native source identifier '
                                                                             'carried unchanged from the '
                                                                             'public parent; joins one '
                                                                             'lifecycle row to that research '
                                                                             'row.',
                                                           'pathway_oid': 'Native source identifier carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                           'patient_event_key': 'Deterministic SHA-256 event '
                                                                                'key carried unchanged from '
                                                                                'the public parent; joins '
                                                                                'one lifecycle row to that '
                                                                                'event row.',
                                                           'patient_event_row_key': 'Deterministic row-level '
                                                                                    'key carried unchanged '
                                                                                    'from '
                                                                                    'events_patient_event; '
                                                                                    'joins one lifecycle row '
                                                                                    'to one event-index row.',
                                                           'period_business_key': 'Deterministic v2 key '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                           'period_oid': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'person_address_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'person_attribute_key': 'Deterministic v2 key '
                                                                                   'carried unchanged from '
                                                                                   'the public parent; joins '
                                                                                   'one lifecycle row to '
                                                                                   'that research row.',
                                                           'person_death_evidence_key': 'Deterministic v2 '
                                                                                        'key carried '
                                                                                        'unchanged from the '
                                                                                        'public parent; '
                                                                                        'joins one lifecycle '
                                                                                        'row to that '
                                                                                        'research row.',
                                                           'person_id': 'Native source identifier carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                           'person_id_resolved': 'True when person_id is '
                                                                                 'null or resolves to the '
                                                                                 'governed person spine; '
                                                                                 'false records unresolved '
                                                                                 'linkage without dropping '
                                                                                 'the row.',
                                                           'person_identifier_key': 'Deterministic v2 key '
                                                                                    'carried unchanged from '
                                                                                    'the public parent; '
                                                                                    'joins one lifecycle row '
                                                                                    'to that research row.',
                                                           'person_relationship_key': 'Deterministic v2 key '
                                                                                      'carried unchanged '
                                                                                      'from the public '
                                                                                      'parent; joins one '
                                                                                      'lifecycle row to that '
                                                                                      'research row.',
                                                           'pharmacy_issue_id': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'pm_wait_list_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'practitioner_group_key': 'Deterministic v2 key '
                                                                                     'carried unchanged from '
                                                                                     'the public parent; '
                                                                                     'joins one lifecycle '
                                                                                     'row to that research '
                                                                                     'row.',
                                                           'practitioner_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'practitioner_identifier_key': 'Deterministic v2 '
                                                                                          'key carried '
                                                                                          'unchanged from '
                                                                                          'the public '
                                                                                          'parent; joins one '
                                                                                          'lifecycle row to '
                                                                                          'that research '
                                                                                          'row.',
                                                           'practitioner_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                           'practitioner_location_evidence_key': 'Deterministic '
                                                                                                 'v2 key '
                                                                                                 'carried '
                                                                                                 'unchanged '
                                                                                                 'from the '
                                                                                                 'public '
                                                                                                 'parent; '
                                                                                                 'joins one '
                                                                                                 'lifecycle '
                                                                                                 'row to '
                                                                                                 'that '
                                                                                                 'research '
                                                                                                 'row.',
                                                           'pregnancy_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'pregnancy_reconciliation_key': 'Deterministic v2 '
                                                                                           'key carried '
                                                                                           'unchanged from '
                                                                                           'the public '
                                                                                           'parent; joins '
                                                                                           'one lifecycle '
                                                                                           'row to that '
                                                                                           'research row.',
                                                           'problem_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'procedure_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'pt_prot_reg_id': 'Native source identifier '
                                                                             'carried unchanged from the '
                                                                             'public parent; joins one '
                                                                             'lifecycle row to that research '
                                                                             'row.',
                                                           'ptl_unique_id': 'Native source identifier '
                                                                            'carried unchanged from the '
                                                                            'public parent; joins one '
                                                                            'lifecycle row to that research '
                                                                            'row.',
                                                           'record_status': 'active, superseded or '
                                                                            'retracted, normalised from the '
                                                                            "source's own status fields; "
                                                                            'superseded rows are earlier '
                                                                            'versions the source kept.',
                                                           'record_status_effective_from': 'Timestamp from '
                                                                                           'which the '
                                                                                           'normalised '
                                                                                           'record status '
                                                                                           'applies, when '
                                                                                           'the source '
                                                                                           'supplies one.',
                                                           'record_status_effective_to': 'Timestamp until '
                                                                                         'which the '
                                                                                         'normalised record '
                                                                                         'status applies; '
                                                                                         'null means no '
                                                                                         'source end is '
                                                                                         'known.',
                                                           'referral_oid': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'report_version_id': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'request_thread_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'research_study_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'row_source': 'Physical bronze row source, '
                                                                         'CURRENT or HIST, carried unchanged '
                                                                         'from the public parent; a key '
                                                                         'component because the research '
                                                                         'table is at physical version grain '
                                                                         'and patient_event_key is shared '
                                                                         "across an entry's versions.",
                                                           'rtt_activity_oid': 'Native source identifier '
                                                                               'carried unchanged from the '
                                                                               'public parent; joins one '
                                                                               'lifecycle row to that '
                                                                               'research row.',
                                                           'sch_event_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                           'score_type': 'Primary-key component carried '
                                                                         'unchanged from the public parent; '
                                                                         "combine it with the companion's "
                                                                         'other key columns when joining.',
                                                           'sequence_nbr': 'Primary-key component carried '
                                                                           'unchanged from the public '
                                                                           'parent; combine it with the '
                                                                           "companion's other key columns "
                                                                           'when joining.',
                                                           'service_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                           'service_key': 'Deterministic v2 key carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                           'snapshot_date': 'Primary-key component carried '
                                                                            'unchanged from the public '
                                                                            'parent; combine it with the '
                                                                            "companion's other key columns "
                                                                            'when joining.',
                                                           'source_daily_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                           'source_identifier_id': 'Native source identifier '
                                                                                   'carried unchanged from '
                                                                                   'the public parent; joins '
                                                                                   'one lifecycle row to '
                                                                                   'that research row.',
                                                           'source_object': 'Source-arm discriminator '
                                                                            'carried unchanged from the '
                                                                            'public parent; use it with '
                                                                            'arm-specific native identifiers '
                                                                            'when joining.',
                                                           'source_site': 'Primary-key component carried '
                                                                          'unchanged from the public parent; '
                                                                          "combine it with the companion's "
                                                                          'other key columns when joining.',
                                                           'source_system_oid': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'source_unit': 'Primary-key component carried '
                                                                          'unchanged from the public parent; '
                                                                          "combine it with the companion's "
                                                                          'other key columns when joining.',
                                                           'source_update_timestamp': 'Native source-system '
                                                                                      'update timestamp '
                                                                                      'carried through the '
                                                                                      'canonical silver '
                                                                                      'query.',
                                                           'source_version_id': 'Native source version '
                                                                                'identifier carried '
                                                                                'unchanged from the public '
                                                                                'parent; CURRENT rows carry '
                                                                                '-1. A key component '
                                                                                'alongside row_source.',
                                                           'surg_case_proc_id': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                           'susceptibility_result_id': 'Native source '
                                                                                       'identifier carried '
                                                                                       'unchanged from the '
                                                                                       'public parent; joins '
                                                                                       'one lifecycle row to '
                                                                                       'that research row.',
                                                           'theatre_attendance_key': 'Deterministic v2 key '
                                                                                     'carried unchanged from '
                                                                                     'the public parent; '
                                                                                     'joins one lifecycle '
                                                                                     'row to that research '
                                                                                     'row.',
                                                           'theatre_case_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                           'theatre_case_milestone_key': 'Deterministic v2 '
                                                                                         'key carried '
                                                                                         'unchanged from the '
                                                                                         'public parent; '
                                                                                         'joins one '
                                                                                         'lifecycle row to '
                                                                                         'that research row.',
                                                           'theatre_implant_key': 'Deterministic v2 key '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                           'transfusion_event_key': 'Deterministic v2 key '
                                                                                    'carried unchanged from '
                                                                                    'the public parent; '
                                                                                    'joins one lifecycle row '
                                                                                    'to that research row.',
                                                           'transfusion_key': 'Deterministic v2 key carried '
                                                                              'unchanged from the public '
                                                                              'parent; joins one lifecycle '
                                                                              'row to that research row.',
                                                           'treatment_cycle_id': 'Native source identifier '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                           'treatment_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                           'update_count': 'Primary-key component carried '
                                                                           'unchanged from the public '
                                                                           'parent; combine it with the '
                                                                           "companion's other key columns "
                                                                           'when joining.',
                                                           'valid_from_datetime': 'Primary-key component '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; '
                                                                                  'combine it with the '
                                                                                  "companion's other key "
                                                                                  'columns when joining.',
                                                           'value_set_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                           'waiting_list_oid': 'Native source identifier '
                                                                               'carried unchanged from the '
                                                                               'public parent; joins one '
                                                                               'lifecycle row to that '
                                                                               'research row.',
                                                           'waiting_list_snapshot_key': 'Deterministic v2 '
                                                                                        'key carried '
                                                                                        'unchanged from the '
                                                                                        'public parent; '
                                                                                        'joins one lifecycle '
                                                                                        'row to that '
                                                                                        'research row.'},
                                               'table': 'Internal quality and batch metadata for '
                                                        'clinical_maternity_care_contact; same row grain as '
                                                        'the research table. Join keys: patient_event_key, '
                                                        'care_contact_id, pregnancy_id.'},
 'clinical_maternity_care_contact': {'columns': {'admin_category': 'The ADMINISTRATIVE CATEGORY CODE '
                                                                   'recorded for PATIENT ACTIVITY, '
                                                                   'indicating whether the patient qualifies '
                                                                   'for free NHS healthcare or is paying for '
                                                                   'treatment.',
                                                 'attend_code': 'Indicates whether an APPOINTMENT for a CARE '
                                                                'CONTACT took place and if the APPOINTMENT '
                                                                'did not take place it also indicates if '
                                                                'advance warning was given.',
                                                 'cancel_datetime': 'Date and time associated with cancel '
                                                                    'for the maternity care contact record. '
                                                                    'It is derived from bronze field '
                                                                    '`CANCELDATE_CLEAN` in '
                                                                    '`4_prod.bronze.map_maternity_care_contact`. '
                                                                    'Source precision and timezone handling '
                                                                    'follow the pipeline expression; null '
                                                                    'means the time was unavailable.',
                                                 'cancel_reason': 'The reason that a Care Contact was '
                                                                  'cancelled.',
                                                 'care_contact_id': 'MSDS CARECONID; primary key of this '
                                                                    'table.',
                                                 'confidentiality_code': 'Source confidentiality '
                                                                         'classification attached to the '
                                                                         'record for each maternity care '
                                                                         'contact record. It is produced by '
                                                                         'the silver transformation and has '
                                                                         'no direct bronze-column lineage '
                                                                         'entry. Source code meanings and '
                                                                         'sentinel values are retained '
                                                                         'unless the pipeline explicitly '
                                                                         'maps them; null means no code was '
                                                                         'supplied.',
                                                 'consult_type': 'This indicates the type of consultation '
                                                                 'for a SERVICE.',
                                                 'contact_subject': 'The person who was the subject of the '
                                                                    'Care Contact.',
                                                 'duration': 'The total duration of the direct clinical '
                                                             'contact at CARE CONTACT in minutes, excluding '
                                                             'any administration time and travel time.',
                                                 'encounter_id': 'Native Millennium ENCNTR_ID as BIGINT when '
                                                                 'available.',
                                                 'event_datetime': 'Date and time when the represented '
                                                                   'clinical or administrative event '
                                                                   'occurred for each maternity care contact '
                                                                   'record. It is derived from bronze field '
                                                                   '`CCONTACTDATETIME_CLEAN` in '
                                                                   '`4_prod.bronze.map_maternity_care_contact`. '
                                                                   'Source precision and timezone handling '
                                                                   'follow the pipeline expression; null '
                                                                   'means the time was unavailable.',
                                                 'event_datetime_local': 'event_datetime in Europe/London '
                                                                         'wall-clock time (GMT/BST). '
                                                                         'Millennium rows take the bronze '
                                                                         '*_LOCAL companions of the same '
                                                                         'source columns and fallback order; '
                                                                         'rows from local-clock sources '
                                                                         '(LUNA, PACS/DICOM, TFC LIMS, '
                                                                         'CCMDS, MSDS, BadgerNet, EndoBase, '
                                                                         'SLAM, iWeb, Datix and similar) '
                                                                         'carry event_datetime unchanged. '
                                                                         'event_datetime is a UTC instant '
                                                                         'for Millennium rows, so take local '
                                                                         'calendar dates and clock times '
                                                                         'from this column.',
                                                 'event_end_datetime': 'Date and time when the represented '
                                                                       'clinical or administrative event '
                                                                       'ended for each maternity care '
                                                                       'contact record. It is produced by '
                                                                       'the silver transformation and has no '
                                                                       'direct bronze-column lineage entry. '
                                                                       'Source precision and timezone '
                                                                       'handling follow the pipeline '
                                                                       'expression; null means the time was '
                                                                       'unavailable.',
                                                 'event_end_datetime_local': 'event_end_datetime in '
                                                                             'Europe/London wall-clock time '
                                                                             '(GMT/BST), by the same rule as '
                                                                             'event_datetime_local; null '
                                                                             'where event_end_datetime is '
                                                                             'null.',
                                                 'fact_category': 'Contract category used to group the '
                                                                  'record with comparable clinical facts for '
                                                                  'each maternity care contact record. It is '
                                                                  'produced by the silver transformation and '
                                                                  'has no direct bronze-column lineage '
                                                                  'entry. Whitespace and source sentinel '
                                                                  'text are retained unless the pipeline '
                                                                  'explicitly normalizes them; null means no '
                                                                  'value was supplied.',
                                                 'gp_therapy_ind': 'An indicator of whether a Care Activity '
                                                                   'was delivered as Group Therapy.',
                                                 'journey_pregnancy_key': 'Deterministic SHA-256 key for the '
                                                                          'pregnancy journey.',
                                                 'loaded_at': 'map_maternity_care_contact.ADC_UPDT carried '
                                                              'unchanged from the deduplicated contact '
                                                              'source row. Identity fan-out is collapsed '
                                                              'without aggregating this clock; the joined '
                                                              'pregnancy spine does not contribute a load '
                                                              'timestamp. This is not the Silver refresh '
                                                              'time.',
                                                 'location_code': 'The type of physical LOCATION where '
                                                                  'PATIENTS are seen or where SERVICES are '
                                                                  'provided.',
                                                 'medium': 'Identifies the communication mechanism used to '
                                                           'relay information between the CARE PROFESSIONAL '
                                                           'and the PERSON who is the subject of the '
                                                           'consultation, during a CARE ACTIVITY.',
                                                 'organization_id': 'Native Millennium organization '
                                                                    'identifier as BIGINT when available.',
                                                 'patient_event_key': 'Deterministic event key derived from '
                                                                      'source identifiers; retained as a '
                                                                      'stable join key.',
                                                 'person_id': 'Maternal Millennium person identifier, '
                                                              'exposed as BIGINT. Silver prefers Person_ID '
                                                              'from the linked pregnancy spine, falling back '
                                                              'to the MSDS adapter PERSON_ID only when its '
                                                              'source-row group has one distinct person '
                                                              'identifier. Null if neither yields an '
                                                              'identifier.',
                                                 'pregnancy_id': 'Source-system identifier for the pregnancy '
                                                                 'associated with each maternity care '
                                                                 'contact record. It is derived from bronze '
                                                                 'field `PREGNANCY_ID_PARSED` in '
                                                                 '`4_prod.bronze.map_maternity_care_contact`. '
                                                                 'Its uniqueness is limited to the '
                                                                 'originating source namespace; null means '
                                                                 'no identifier was supplied.',
                                                 'pregnancy_orphan_ind': 'Unique pregnancy episode '
                                                                         'identifier.',
                                                 'record_status': 'Literal active for every retained MSDS '
                                                                  'maternity-contact row. This is not '
                                                                  'derived from attendance, cancellation or '
                                                                  'source-presence fields; a cancelled '
                                                                  'contact can still carry this normalized '
                                                                  'row-status label.',
                                                 'record_status_effective_from': 'map_maternity_care_contact.CCONTACTDATETIME_CLEAN '
                                                                                 'carried unchanged as the '
                                                                                 'history start. This is the '
                                                                                 'recorded contact time, not '
                                                                                 'an independently observed '
                                                                                 'row-status change; a '
                                                                                 'missing source value '
                                                                                 'remains null.',
                                                 'record_status_effective_to': 'Always NULL as a TIMESTAMP '
                                                                               'in the maternity-contact '
                                                                               'projection. The pipeline '
                                                                               'supplies no row-status end '
                                                                               'boundary and does not '
                                                                               'substitute cancellation, '
                                                                               'replacement-appointment or '
                                                                               'ingestion timestamps.',
                                                 'replacement_appointment_datetime': 'Date and time '
                                                                                     'associated with '
                                                                                     'replacement '
                                                                                     'appointment for the '
                                                                                     'maternity care contact '
                                                                                     'record. It is derived '
                                                                                     'from bronze field '
                                                                                     '`REPLAPPTDATE_CLEAN` '
                                                                                     'in '
                                                                                     '`4_prod.bronze.map_maternity_care_contact`. '
                                                                                     'Source precision and '
                                                                                     'timezone handling '
                                                                                     'follow the pipeline '
                                                                                     'expression; null means '
                                                                                     'the time was '
                                                                                     'unavailable.',
                                                 'replacement_offer_datetime': 'Date and time associated '
                                                                               'with replacement offer for '
                                                                               'the maternity care contact '
                                                                               'record. It is derived from '
                                                                               'bronze field '
                                                                               '`REPLAPPTOFFDATE_CLEAN` in '
                                                                               '`4_prod.bronze.map_maternity_care_contact`. '
                                                                               'Source precision and '
                                                                               'timezone handling follow the '
                                                                               'pipeline expression; null '
                                                                               'means the time was '
                                                                               'unavailable.',
                                                 'site_id': 'ORGANISATION SITE IDENTIFIER (OF TREATMENT) is '
                                                            'the ORGANISATION IDENTIFIER of the Organisation '
                                                            'Site where the PATIENT was treated.',
                                                 'source_code': 'Code supplied by the originating source '
                                                                'system for the represented concept for each '
                                                                'maternity care contact record. It is '
                                                                'produced by the silver transformation and '
                                                                'has no direct bronze-column lineage entry. '
                                                                'Source code meanings and sentinel values '
                                                                'are retained unless the pipeline explicitly '
                                                                'maps them; null means no code was supplied.',
                                                 'source_coding_system': 'Coding system or source namespace '
                                                                         'in which the source code is '
                                                                         'defined for each maternity care '
                                                                         'contact record. It is produced by '
                                                                         'the silver transformation and has '
                                                                         'no direct bronze-column lineage '
                                                                         'entry. Source code meanings and '
                                                                         'sentinel values are retained '
                                                                         'unless the pipeline explicitly '
                                                                         'maps them; null means no code was '
                                                                         'supplied.',
                                                 'source_display': 'Human-readable label supplied by the '
                                                                   'source system for the source code for '
                                                                   'each maternity care contact record. It '
                                                                   'is produced by the silver transformation '
                                                                   'and has no direct bronze-column lineage '
                                                                   'entry. Whitespace and source sentinel '
                                                                   'text are retained unless the pipeline '
                                                                   'explicitly normalizes them; null means '
                                                                   'no value was supplied.',
                                                 'source_feed': 'Originating data feed responsible for the '
                                                                'record for each maternity care contact '
                                                                'record. It is produced by the silver '
                                                                'transformation and has no direct '
                                                                'bronze-column lineage entry. Whitespace and '
                                                                'source sentinel text are retained unless '
                                                                'the pipeline explicitly normalizes them; '
                                                                'null means no value was supplied.',
                                                 'source_link_status': 'Processing or clinical status of '
                                                                       'source link for the maternity care '
                                                                       'contact record. It is derived from '
                                                                       'bronze field `PERSON_ID` in '
                                                                       '`4_prod.bronze.map_maternity_care_contact`, '
                                                                       'selected as the provenance anchor '
                                                                       'from 2 recorded bronze source '
                                                                       'fields. Whitespace and source '
                                                                       'sentinel text are retained unless '
                                                                       'the pipeline explicitly normalizes '
                                                                       'them; null means no value was '
                                                                       'supplied.',
                                                 'source_update_timestamp': 'map_maternity_care_contact.RECORD_UPDATED_DT '
                                                                            'carried unchanged from the '
                                                                            'deduplicated contact source '
                                                                            'row. This is not the '
                                                                            'pregnancy-spine update clock or '
                                                                            'Silver refresh time; a missing '
                                                                            'source timestamp remains null.',
                                                 'spine_person_mismatch_ind': 'Unique MAT person identifier '
                                                                              'for the mother.',
                                                 'subject_id_system': 'Unique MAT person identifier for the '
                                                                      'mother.',
                                                 'subject_key': 'Deterministic SHA-256 over the strongest '
                                                                'source identifier. Not salted, not secret; '
                                                                'a stable join key across feeds where '
                                                                'person_id is unresolved.',
                                                 'vip_ind': 'Indicator that the source record carries VIP '
                                                            'handling status for each maternity care contact '
                                                            'record. It is produced by the silver '
                                                            'transformation and has no direct bronze-column '
                                                            'lineage entry. Null means the source did not '
                                                            'state the indicator and must not be interpreted '
                                                            'as false.',
                                                 'withheld_identity_ind': 'Indicator that the source '
                                                                          'identity was deliberately '
                                                                          'withheld for each maternity care '
                                                                          'contact record. It is produced by '
                                                                          'the silver transformation and has '
                                                                          'no direct bronze-column lineage '
                                                                          'entry. Null means the source did '
                                                                          'not state the indicator and must '
                                                                          'not be interpreted as false.'},
                                     'table': 'One MSDS maternity care contact with pregnancy-spine identity '
                                              'recovery.'}}

# INSR_R4_SILVER_V1 (module_list): generated by r4/release/gen_silver_components.py; edit the generator, not this.
MATERNITY_CONTACT_PUBLIC_COLUMNS = list(MATERNITY_CONTACT_PUBLIC_COLUMNS) + ['identity_status']  # decision 1: contract columns, additions last

# MSDS_DECODE_20261128: NHS descriptions of the coded MSDS items (and three items bronze lands that silver did not
# publish). The expressions are in journey._maternity_care_contact_canonical; additions last.
_MSDS_DECODE_COLUMNS = ['attend_display',
 'consult_type_display',
 'contact_subject_display',
 'medium_display',
 'admin_category_display',
 'gp_therapy_ind_display',
 'cancel_reason_display',
 'location_display']
MATERNITY_CONTACT_SOURCE_COLUMNS = list(MATERNITY_CONTACT_SOURCE_COLUMNS) + _MSDS_DECODE_COLUMNS
MATERNITY_CONTACT_PUBLIC_COLUMNS = list(MATERNITY_CONTACT_PUBLIC_COLUMNS) + _MSDS_DECODE_COLUMNS
COMMENTS['clinical_maternity_care_contact']['columns'].update({'admin_category_display': 'NHS Data Dictionary description of admin_category (ADMINISTRATIVE CATEGORY CODE, '
                           'MSDS M201040), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, '
                           '15-02-2023); NULL when the code is not in that list.',
 'attend_display': 'NHS Data Dictionary description of attend_code (ATTENDED OR DID NOT ATTEND CODE, MSDS '
                   'M201120), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); NULL when '
                   'the code is not in that list.',
 'cancel_reason_display': 'NHS Data Dictionary description of cancel_reason (CARE CONTACT CANCELLATION '
                          'REASON, MSDS M201140), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, '
                          '15-02-2023); NULL when the code is not in that list.',
 'consult_type_display': 'NHS Data Dictionary description of consult_type (CONSULTATION TYPE, MSDS M201060), '
                         'from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); NULL when the '
                         'code is not in that list.',
 'contact_subject_display': 'NHS Data Dictionary description of contact_subject (CARE CONTACT SUBJECT, MSDS '
                            'M201070), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); '
                            'NULL when the code is not in that list.',
 'gp_therapy_ind_display': 'NHS Data Dictionary description of gp_therapy_ind (GROUP THERAPY INDICATOR, MSDS '
                           'M201110), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); '
                           'NULL when the code is not in that list.',
 'location_display': 'NHS Data Dictionary description of location_code (ACTIVITY LOCATION TYPE CODE, MSDS '
                     'M201090), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); NULL '
                     'when the code is not in that list.',
 'medium_display': 'NHS Data Dictionary description of medium (CONSULTATION MEDIUM USED, MSDS M201080), from '
                   '3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); NULL when the code is '
                   'not in that list.'})
