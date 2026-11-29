"""Silver specialist.baby_delivery: 2 dataset(s).

- datasets: clinical_baby_delivery, _clinical_baby_delivery_metadata
- moved verbatim from: 3_silver_specialist_care:7490, 3_silver_specialist_care:7545, 3_silver_specialist_care:7597, 3_silver_specialist_care:7656, 3_silver_specialist_care:7661, 3_silver_specialist_care:7673

Generated once by INSR R3 (release INSR_20261029); edit this file directly from now on.
"""


from silver_core.journey_core import _n
from silver_tables._common.journey import _baby_delivery_canonical


from silver_core.table_spec import (CrossQc, CrossQcBinding, TableCollector, ValuePolicy,
                                    ValuePolicyBinding, activate, finalise)

SPECS = []
COLLECT = TableCollector(SPECS)
activate(COLLECT)
materialized_view = COLLECT.materialized_view
dp = COLLECT


# Clinical / baby delivery

# contract v2: retain the full canonical shape for internal reuse.
BABY_DELIVERY_SOURCE_COLUMNS = [
    "patient_event_key",
    "source_row_hash",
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
    "baby_person_id",
    "birth_order",
    "pregnancy_outcome",
    "delivery_method_code",
    "phenotypic_sex",
    "gestation_length_birth",
    "delivery_method_display",
    "gestation_length_days",
    "gestation_length_weeks",
    "birthweight",
    "apgar_5",
    "baby_death_datetime",
    "first_feed_datetime",
    "first_feed_code",
    "first_feed_breast_milk_status",
    "breast_milk_status_discharge",
    "skin_to_skin_ind",
    "baby_discharge_datetime",
    "delivery_org_site",
    "birth_setting",
    "birth_place_type",
    "midwifery_place_type",
    "labour_delivery_id",
    "labour_delivery_key",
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
BABY_DELIVERY_PUBLIC_COLUMNS = [
    'patient_event_key',
    'source_row_hash',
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
    'baby_person_id',
    'birth_order',
    'pregnancy_outcome',
    'delivery_method_code',
    'phenotypic_sex',
    'gestation_length_birth',
    'birthweight',
    'apgar_5',
    'baby_death_datetime',
    'first_feed_datetime',
    'first_feed_code',
    'first_feed_breast_milk_status',
    'breast_milk_status_discharge',
    'skin_to_skin_ind',
    'baby_discharge_datetime',
    'delivery_org_site',
    'birth_setting',
    'birth_place_type',
    'midwifery_place_type',
    'labour_delivery_id',
    'labour_delivery_key',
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


BABY_DELIVERY_LIFECYCLE_COLUMNS = [
    'patient_event_key',
    'identity_status',
    'load_batch_id',
]


# contract v2: one canonical DataFrame feeds the research table and any internal metadata projection.
def _lifecycle_source_baby_delivery():
    # Assemble baby delivery rows with lifecycle and source evidence for the public product and
    # its internal metadata.
    return _baby_delivery_canonical().select(*BABY_DELIVERY_SOURCE_COLUMNS)


@materialized_view(
    name=_n("journey_clinical.baby_delivery"),
    table_properties={"delta.dataSkippingStatsColumns": "person_id,event_datetime"},
    cluster_by=["person_id", "event_datetime"], refresh_policy="auto",
)
def baby_delivery():
    # Build the declared dataset: One MSDS baby-delivery row with mother identity re-derived
    # through pregnancy.
    return _lifecycle_source_baby_delivery().select(*BABY_DELIVERY_PUBLIC_COLUMNS)


@materialized_view(
    name=_n('journey_clinical._baby_delivery_metadata'),
    refresh_policy="auto",
)
def baby_delivery_lifecycle():
    # Build the declared dataset: Internal quality and batch metadata for
    # clinical_baby_delivery; same row grain as the research table. Join keys:
    # patient_event_key.
    return (_lifecycle_source_baby_delivery()).select(*BABY_DELIVERY_LIFECYCLE_COLUMNS)


VALUE_POLICIES = {}


WRAP_POLICY = frozenset()


finalise(SPECS, VALUE_POLICIES, WRAP_POLICY)


COMMENTS = {'_clinical_baby_delivery_metadata': {'columns': {'activity_date': 'Primary-key component carried unchanged '
                                                                   'from the public parent; combine it with '
                                                                   "the companion's other key columns when "
                                                                   'joining.',
                                                  'activity_record_id': 'Native source identifier carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'admission_key': 'Deterministic v2 key carried unchanged '
                                                                   'from the public parent; joins one '
                                                                   'lifecycle row to that research row.',
                                                  'allergy_instance_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                  'aria_dx_id': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'aria_pt_id': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'artifact_link_key': 'Deterministic v2 key carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'birth_row_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'bloodtrack_transaction_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                  'cancer_treatment_cycle_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                  'care_contact_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'care_participation_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                  'cds_id': 'Native source identifier carried unchanged from '
                                                            'the public parent; joins one lifecycle row to '
                                                            'that research row.',
                                                  'chemotherapy_course_id': 'Native source identifier '
                                                                            'carried unchanged from the '
                                                                            'public parent; joins one '
                                                                            'lifecycle row to that research '
                                                                            'row.',
                                                  'community_care_activity_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                  'community_care_contact_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                  'concept_map_key': 'Deterministic v2 key carried unchanged '
                                                                     'from the public parent; joins one '
                                                                     'lifecycle row to that research row.',
                                                  'cost_line_item_key': 'Deterministic v2 key carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'dcp_forms_activity_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                  'device_mapping_key': 'Deterministic v2 key carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'diagnosis_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'dicom_path': 'Primary-key component carried unchanged '
                                                                'from the public parent; combine it with the '
                                                                "companion's other key columns when joining.",
                                                  'doc_response_key': 'Deterministic v2 key carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'elective_access_procedure_key': 'Deterministic v2 key '
                                                                                   'carried unchanged from '
                                                                                   'the public parent; joins '
                                                                                   'one lifecycle row to '
                                                                                   'that research row.',
                                                  'encounter_attribute_key': 'Deterministic v2 key carried '
                                                                             'unchanged from the public '
                                                                             'parent; joins one lifecycle '
                                                                             'row to that research row.',
                                                  'encounter_bounds_key': 'Deterministic v2 key carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                  'encounter_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'encounter_id_resolved': 'True when encounter_id is null '
                                                                           'or resolves to the governed '
                                                                           'encounter spine; false records '
                                                                           'unresolved linkage without '
                                                                           'dropping the row.',
                                                  'encounter_identifier_key': 'Deterministic v2 key carried '
                                                                              'unchanged from the public '
                                                                              'parent; joins one lifecycle '
                                                                              'row to that research row.',
                                                  'encounter_key': 'Deterministic v2 key carried unchanged '
                                                                   'from the public parent; joins one '
                                                                   'lifecycle row to that research row.',
                                                  'endobase_exam_id': 'Native source identifier carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'endobase_exam_term_id': 'Native source identifier carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                  'entity_id': 'Native source identifier carried unchanged '
                                                               'from the public parent; joins one lifecycle '
                                                               'row to that research row.',
                                                  'entry_id': 'Native source identifier carried unchanged '
                                                              'from the public parent; joins one lifecycle '
                                                              'row to that research row.',
                                                  'episode_encounter_key': 'Deterministic v2 key carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                  'episode_encounter_reltn_id': 'Native source identifier '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                  'episode_id': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'episode_id_resolved': 'True when episode_id is null or '
                                                                         'resolves to the governed episode '
                                                                         'spine; false records unresolved '
                                                                         'linkage without dropping the row.',
                                                  'episode_key': 'Deterministic v2 key carried unchanged '
                                                                 'from the public parent; joins one '
                                                                 'lifecycle row to that research row.',
                                                  'event_after_death_30d': 'True when the event timestamp is '
                                                                           'more than 30 days after the '
                                                                           "resolved person's death "
                                                                           'timestamp; silver records the '
                                                                           'doubt and does not filter the '
                                                                           'row.',
                                                  'event_before_birth': 'True when the event timestamp '
                                                                        "precedes the resolved person's "
                                                                        'birth timestamp; silver records the '
                                                                        'doubt and does not filter the row.',
                                                  'event_id': 'Native source identifier carried unchanged '
                                                              'from the public parent; joins one lifecycle '
                                                              'row to that research row.',
                                                  'extract_cd': 'Primary-key component carried unchanged '
                                                                'from the public parent; combine it with the '
                                                                "companion's other key columns when joining.",
                                                  'fhx_activity_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'gene_tested_row_key': 'Deterministic v2 key carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                  'genetic_result_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'genetic_test_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'homecare_request_item_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                  'identity_status': 'Subject identity resolution state '
                                                                     'recorded by the silver canonical '
                                                                     'query.',
                                                  'implant_event_id': 'Native source identifier carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'implant_sequence': 'Primary-key component carried '
                                                                      'unchanged from the public parent; '
                                                                      "combine it with the companion's other "
                                                                      'key columns when joining.',
                                                  'indication_id': 'Native source identifier carried '
                                                                   'unchanged from the public parent; joins '
                                                                   'one lifecycle row to that research row.',
                                                  'is_illogical': 'Source RTT chronology flag indicating an '
                                                                  'illogical activity sequence; retained for '
                                                                  'the gold drop rule.',
                                                  'journey_key': 'Deterministic v2 key carried unchanged '
                                                                 'from the public parent; joins one '
                                                                 'lifecycle row to that research row.',
                                                  'journey_link_key': 'Deterministic v2 key carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'journey_participant_key': 'Deterministic v2 key carried '
                                                                             'unchanged from the public '
                                                                             'parent; joins one lifecycle '
                                                                             'row to that research row.',
                                                  'labour_delivery_id': 'Native source identifier carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'load_batch_id': 'Deterministic batch token derived from '
                                                                   "the source row's bronze load timestamp.",
                                                  'loaded_at': 'Latest bronze load timestamp contributing to '
                                                               'the public row; never the lifecycle '
                                                               "pipeline's wall-clock time.",
                                                  'location_code': 'Primary-key component carried unchanged '
                                                                   'from the public parent; combine it with '
                                                                   "the companion's other key columns when "
                                                                   'joining.',
                                                  'location_key': 'Deterministic v2 key carried unchanged '
                                                                  'from the public parent; joins one '
                                                                  'lifecycle row to that research row.',
                                                  'location_stay_key': 'Deterministic v2 key carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'mc_device_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'microbiology_isolate_id': 'Native source identifier '
                                                                             'carried unchanged from the '
                                                                             'public parent; joins one '
                                                                             'lifecycle row to that research '
                                                                             'row.',
                                                  'order_id': 'Native source identifier carried unchanged '
                                                              'from the public parent; joins one lifecycle '
                                                              'row to that research row.',
                                                  'organization_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'organization_key': 'Deterministic v2 key carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'pacs_examination_id': 'Native source identifier carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                  'pacs_report_id': 'Native source identifier carried '
                                                                    'unchanged from the public parent; joins '
                                                                    'one lifecycle row to that research row.',
                                                  'pathway_oid': 'Native source identifier carried unchanged '
                                                                 'from the public parent; joins one '
                                                                 'lifecycle row to that research row.',
                                                  'patient_event_key': 'Deterministic SHA-256 event key '
                                                                       'carried unchanged from the public '
                                                                       'parent; joins one lifecycle row to '
                                                                       'that event row.',
                                                  'patient_event_row_key': 'Deterministic row-level key '
                                                                           'carried unchanged from '
                                                                           'events_patient_event; joins one '
                                                                           'lifecycle row to one event-index '
                                                                           'row.',
                                                  'period_business_key': 'Deterministic v2 key carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                  'period_oid': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'person_address_key': 'Deterministic v2 key carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'person_attribute_key': 'Deterministic v2 key carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                  'person_death_evidence_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.',
                                                  'person_id': 'Native source identifier carried unchanged '
                                                               'from the public parent; joins one lifecycle '
                                                               'row to that research row.',
                                                  'person_id_resolved': 'True when person_id is null or '
                                                                        'resolves to the governed person '
                                                                        'spine; false records unresolved '
                                                                        'linkage without dropping the row.',
                                                  'person_identifier_key': 'Deterministic v2 key carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                  'person_relationship_key': 'Deterministic v2 key carried '
                                                                             'unchanged from the public '
                                                                             'parent; joins one lifecycle '
                                                                             'row to that research row.',
                                                  'pharmacy_issue_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'pm_wait_list_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'practitioner_group_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                  'practitioner_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'practitioner_identifier_key': 'Deterministic v2 key '
                                                                                 'carried unchanged from the '
                                                                                 'public parent; joins one '
                                                                                 'lifecycle row to that '
                                                                                 'research row.',
                                                  'practitioner_key': 'Deterministic v2 key carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'practitioner_location_evidence_key': 'Deterministic v2 '
                                                                                        'key carried '
                                                                                        'unchanged from the '
                                                                                        'public parent; '
                                                                                        'joins one lifecycle '
                                                                                        'row to that '
                                                                                        'research row.',
                                                  'pregnancy_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'pregnancy_reconciliation_key': 'Deterministic v2 key '
                                                                                  'carried unchanged from '
                                                                                  'the public parent; joins '
                                                                                  'one lifecycle row to that '
                                                                                  'research row.',
                                                  'problem_id': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'procedure_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'pt_prot_reg_id': 'Native source identifier carried '
                                                                    'unchanged from the public parent; joins '
                                                                    'one lifecycle row to that research row.',
                                                  'ptl_unique_id': 'Native source identifier carried '
                                                                   'unchanged from the public parent; joins '
                                                                   'one lifecycle row to that research row.',
                                                  'record_status': 'active, superseded or retracted, '
                                                                   "normalised from the source's own status "
                                                                   'fields; superseded rows are earlier '
                                                                   'versions the source kept.',
                                                  'record_status_effective_from': 'Timestamp from which the '
                                                                                  'normalised record status '
                                                                                  'applies, when the source '
                                                                                  'supplies one.',
                                                  'record_status_effective_to': 'Timestamp until which the '
                                                                                'normalised record status '
                                                                                'applies; null means no '
                                                                                'source end is known.',
                                                  'referral_oid': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'report_version_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'request_thread_key': 'Deterministic v2 key carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'research_study_key': 'Deterministic v2 key carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'row_source': 'Physical bronze row source, CURRENT or '
                                                                'HIST, carried unchanged from the public '
                                                                'parent; a key component because the '
                                                                'research table is at physical version grain '
                                                                'and patient_event_key is shared across an '
                                                                "entry's versions.",
                                                  'rtt_activity_oid': 'Native source identifier carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'sch_event_id': 'Native source identifier carried '
                                                                  'unchanged from the public parent; joins '
                                                                  'one lifecycle row to that research row.',
                                                  'score_type': 'Primary-key component carried unchanged '
                                                                'from the public parent; combine it with the '
                                                                "companion's other key columns when joining.",
                                                  'sequence_nbr': 'Primary-key component carried unchanged '
                                                                  'from the public parent; combine it with '
                                                                  "the companion's other key columns when "
                                                                  'joining.',
                                                  'service_id': 'Native source identifier carried unchanged '
                                                                'from the public parent; joins one lifecycle '
                                                                'row to that research row.',
                                                  'service_key': 'Deterministic v2 key carried unchanged '
                                                                 'from the public parent; joins one '
                                                                 'lifecycle row to that research row.',
                                                  'snapshot_date': 'Primary-key component carried unchanged '
                                                                   'from the public parent; combine it with '
                                                                   "the companion's other key columns when "
                                                                   'joining.',
                                                  'source_daily_id': 'Native source identifier carried '
                                                                     'unchanged from the public parent; '
                                                                     'joins one lifecycle row to that '
                                                                     'research row.',
                                                  'source_identifier_id': 'Native source identifier carried '
                                                                          'unchanged from the public parent; '
                                                                          'joins one lifecycle row to that '
                                                                          'research row.',
                                                  'source_object': 'Source-arm discriminator carried '
                                                                   'unchanged from the public parent; use it '
                                                                   'with arm-specific native identifiers '
                                                                   'when joining.',
                                                  'source_site': 'Primary-key component carried unchanged '
                                                                 'from the public parent; combine it with '
                                                                 "the companion's other key columns when "
                                                                 'joining.',
                                                  'source_system_oid': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'source_unit': 'Primary-key component carried unchanged '
                                                                 'from the public parent; combine it with '
                                                                 "the companion's other key columns when "
                                                                 'joining.',
                                                  'source_update_timestamp': 'Native source-system update '
                                                                             'timestamp carried through the '
                                                                             'canonical silver query.',
                                                  'source_version_id': 'Native source version identifier '
                                                                       'carried unchanged from the public '
                                                                       'parent; CURRENT rows carry -1. A key '
                                                                       'component alongside row_source.',
                                                  'surg_case_proc_id': 'Native source identifier carried '
                                                                       'unchanged from the public parent; '
                                                                       'joins one lifecycle row to that '
                                                                       'research row.',
                                                  'susceptibility_result_id': 'Native source identifier '
                                                                              'carried unchanged from the '
                                                                              'public parent; joins one '
                                                                              'lifecycle row to that '
                                                                              'research row.',
                                                  'theatre_attendance_key': 'Deterministic v2 key carried '
                                                                            'unchanged from the public '
                                                                            'parent; joins one lifecycle row '
                                                                            'to that research row.',
                                                  'theatre_case_key': 'Deterministic v2 key carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'theatre_case_milestone_key': 'Deterministic v2 key '
                                                                                'carried unchanged from the '
                                                                                'public parent; joins one '
                                                                                'lifecycle row to that '
                                                                                'research row.',
                                                  'theatre_implant_key': 'Deterministic v2 key carried '
                                                                         'unchanged from the public parent; '
                                                                         'joins one lifecycle row to that '
                                                                         'research row.',
                                                  'transfusion_event_key': 'Deterministic v2 key carried '
                                                                           'unchanged from the public '
                                                                           'parent; joins one lifecycle row '
                                                                           'to that research row.',
                                                  'transfusion_key': 'Deterministic v2 key carried unchanged '
                                                                     'from the public parent; joins one '
                                                                     'lifecycle row to that research row.',
                                                  'treatment_cycle_id': 'Native source identifier carried '
                                                                        'unchanged from the public parent; '
                                                                        'joins one lifecycle row to that '
                                                                        'research row.',
                                                  'treatment_key': 'Deterministic v2 key carried unchanged '
                                                                   'from the public parent; joins one '
                                                                   'lifecycle row to that research row.',
                                                  'update_count': 'Primary-key component carried unchanged '
                                                                  'from the public parent; combine it with '
                                                                  "the companion's other key columns when "
                                                                  'joining.',
                                                  'valid_from_datetime': 'Primary-key component carried '
                                                                         'unchanged from the public parent; '
                                                                         "combine it with the companion's "
                                                                         'other key columns when joining.',
                                                  'value_set_key': 'Deterministic v2 key carried unchanged '
                                                                   'from the public parent; joins one '
                                                                   'lifecycle row to that research row.',
                                                  'waiting_list_oid': 'Native source identifier carried '
                                                                      'unchanged from the public parent; '
                                                                      'joins one lifecycle row to that '
                                                                      'research row.',
                                                  'waiting_list_snapshot_key': 'Deterministic v2 key carried '
                                                                               'unchanged from the public '
                                                                               'parent; joins one lifecycle '
                                                                               'row to that research row.'},
                                      'table': 'Internal quality and batch metadata for '
                                               'clinical_baby_delivery; same row grain as the research '
                                               'table. Join keys: patient_event_key.'},
 'clinical_baby_delivery': {'columns': {'apgar_5': 'MSDS401 Apgar at 5 minutes (empty at source); use '
                                                   'clinical_birth.apgar_5_minute for Millennium Apgar '
                                                   'scores.',
                                        'baby_death_datetime': 'Date and time associated with baby death for '
                                                               'the baby delivery record. It is derived from '
                                                               'bronze field `PERSONDEATHDATETIMEBABY_CLEAN` '
                                                               'in '
                                                               '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                               'Source precision and timezone handling '
                                                               'follow the pipeline expression; null means '
                                                               'the time was unavailable.',
                                        'baby_discharge_datetime': 'Date and time associated with baby '
                                                                   'discharge for the baby delivery record. '
                                                                   'It is derived from bronze field '
                                                                   '`DISCHARGEDATETIMEBABYHSP_CLEAN` in '
                                                                   '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                   'Source precision and timezone handling '
                                                                   'follow the pipeline expression; null '
                                                                   'means the time was unavailable.',
                                        'baby_person_id': 'Millennium identifier of the baby as BIGINT from '
                                                          'bronze BABY_PERSON_ID (0 published as NULL; '
                                                          'INSR_W2 W2.11). Bronze requires one normalized '
                                                          'baby NHS value matching exactly one active '
                                                          'alias-type-18 person. Null when that unique '
                                                          'linkage is unavailable; distinct from maternal '
                                                          'person_id.',
                                        'birth_order': 'Value describing birth order for the baby delivery '
                                                       'record. It is derived from bronze field '
                                                       '`BIRTHORDERMATERNITYSUS` in '
                                                       '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                       'Whitespace and source sentinel text are retained '
                                                       'unless the pipeline explicitly normalizes them; null '
                                                       'means no value was supplied.',
                                        'birth_place_type': 'Value describing birth place type for the baby '
                                                            'delivery record. It is derived from bronze '
                                                            'field `PLACETYPEACTUALDELIVERY` in '
                                                            '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                            'Whitespace and source sentinel text are '
                                                            'retained unless the pipeline explicitly '
                                                            'normalizes them; null means no value was '
                                                            'supplied.',
                                        'birth_setting': 'Value describing birth setting for the baby '
                                                         'delivery record. It is derived from bronze field '
                                                         '`SETTINGPLACEBIRTH` in '
                                                         '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                         'Whitespace and source sentinel text are retained '
                                                         'unless the pipeline explicitly normalizes them; '
                                                         'null means no value was supplied.',
                                        'birthweight': 'MSDS401 birth weight (empty at source); use '
                                                       'clinical_birth.birth_weight_grams for Millennium '
                                                       'birth weights.',
                                        'breast_milk_status_discharge': 'Value describing breast milk status '
                                                                        'discharge for the baby delivery '
                                                                        'record. It is derived from bronze '
                                                                        'field '
                                                                        '`BABYBREASTMILKSTATUSDISCHARGE` in '
                                                                        '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                        'Whitespace and source sentinel text '
                                                                        'are retained unless the pipeline '
                                                                        'explicitly normalizes them; null '
                                                                        'means no value was supplied.',
                                        'confidentiality_code': 'Source confidentiality classification '
                                                                'attached to the record for each baby '
                                                                'delivery record. It is produced by the '
                                                                'silver transformation and has no direct '
                                                                'bronze-column lineage entry. Source code '
                                                                'meanings and sentinel values are retained '
                                                                'unless the pipeline explicitly maps them; '
                                                                'null means no code was supplied.',
                                        'delivery_method_code': 'Source-system code representing delivery '
                                                                'method for the baby delivery record. It is '
                                                                'derived from bronze field '
                                                                '`DELIVERYMETHODCODE` in '
                                                                '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                'Source code meanings and sentinel values '
                                                                'are retained unless the pipeline explicitly '
                                                                'maps them; null means no code was supplied.',
                                        'delivery_org_site': 'Value describing delivery org site for the '
                                                             'baby delivery record. It is derived from '
                                                             'bronze field `ORGSITEIDACTUALDELIVERY` in '
                                                             '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                             'Whitespace and source sentinel text are '
                                                             'retained unless the pipeline explicitly '
                                                             'normalizes them; null means no value was '
                                                             'supplied.',
                                        'encounter_id': 'Native Millennium ENCNTR_ID as BIGINT when '
                                                        'available.',
                                        'event_datetime': 'Date and time when the represented clinical or '
                                                          'administrative event occurred for each baby '
                                                          'delivery record. It is derived from bronze field '
                                                          '`PERSONBIRTHDATETIMEBABY_CLEAN` in '
                                                          '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                          'Source precision and timezone handling follow the '
                                                          'pipeline expression; null means the time was '
                                                          'unavailable.',
                                        'event_datetime_local': 'event_datetime in Europe/London wall-clock '
                                                                'time (GMT/BST). Millennium rows take the '
                                                                'bronze *_LOCAL companions of the same '
                                                                'source columns and fallback order; rows '
                                                                'from local-clock sources (LUNA, PACS/DICOM, '
                                                                'TFC LIMS, CCMDS, MSDS, BadgerNet, EndoBase, '
                                                                'SLAM, iWeb, Datix and similar) carry '
                                                                'event_datetime unchanged. event_datetime is '
                                                                'a UTC instant for Millennium rows, so take '
                                                                'local calendar dates and clock times from '
                                                                'this column.',
                                        'event_end_datetime': 'Date and time when the represented clinical '
                                                              'or administrative event ended for each baby '
                                                              'delivery record. It is derived from bronze '
                                                              'field `DISCHARGEDATETIMEBABYHSP_CLEAN` in '
                                                              '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                              'Source precision and timezone handling follow '
                                                              'the pipeline expression; null means the time '
                                                              'was unavailable.',
                                        'event_end_datetime_local': 'event_end_datetime in Europe/London '
                                                                    'wall-clock time (GMT/BST), by the same '
                                                                    'rule as event_datetime_local; null '
                                                                    'where event_end_datetime is null.',
                                        'fact_category': 'Contract category used to group the record with '
                                                         'comparable clinical facts for each baby delivery '
                                                         'record. It is produced by the silver '
                                                         'transformation and has no direct bronze-column '
                                                         'lineage entry. Whitespace and source sentinel text '
                                                         'are retained unless the pipeline explicitly '
                                                         'normalizes them; null means no value was supplied.',
                                        'first_feed_breast_milk_status': 'Processing or clinical status of '
                                                                         'first feed breast milk for the '
                                                                         'baby delivery record. It is '
                                                                         'derived from bronze field '
                                                                         '`BABYFIRSTFEEDBREASTMILKSTATUS` in '
                                                                         '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                         'Whitespace and source sentinel '
                                                                         'text are retained unless the '
                                                                         'pipeline explicitly normalizes '
                                                                         'them; null means no value was '
                                                                         'supplied.',
                                        'first_feed_code': 'Source-system code representing first feed for '
                                                           'the baby delivery record. It is derived from '
                                                           'bronze field `BABYFIRSTFEEDINDCODE` in '
                                                           '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                           'Source code meanings and sentinel values are '
                                                           'retained unless the pipeline explicitly maps '
                                                           'them; null means no code was supplied.',
                                        'first_feed_datetime': 'Date and time associated with first feed for '
                                                               'the baby delivery record. It is derived from '
                                                               'bronze field `BABYFIRSTFEEDDATETIME_CLEAN` '
                                                               'in '
                                                               '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                               'Source precision and timezone handling '
                                                               'follow the pipeline expression; null means '
                                                               'the time was unavailable.',
                                        'delivery_method_display': 'NHS Data Dictionary description of '
                                                                   'delivery_method_code (DELIVERY METHOD CODE), '
                                                                   'from 3_lookup.omop.value_set_release; NULL '
                                                                   'when the code is not in the loaded value set.',
                                        'gestation_length_days': 'Gestation at birth in completed days (MSDS '
                                                                 'GESTATIONLENGTHBIRTH, typed). Not the same as '
                                                                 'neonatal gestation_days, which is the remainder '
                                                                 'after whole weeks. Gold nulls values outside '
                                                                 '154-315 days.',
                                        'gestation_length_weeks': 'Gestation at birth in completed weeks '
                                                                  '(gestation_length_days div 7).',
                                        'gestation_length_birth': 'Value describing gestation length birth '
                                                                  'for the baby delivery record. It is '
                                                                  'derived from bronze field '
                                                                  '`GESTATIONLENGTHBIRTH` in '
                                                                  '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                  'Whitespace and source sentinel text are '
                                                                  'retained unless the pipeline explicitly '
                                                                  'normalizes them; null means no value was '
                                                                  'supplied.',
                                        'journey_pregnancy_key': 'Deterministic SHA-256 key for the '
                                                                 'pregnancy journey.',
                                        'labour_delivery_id': 'MSDS LABOURDELIVERYID; native linkage to the '
                                                              'labour-delivery record.',
                                        'labour_delivery_key': 'Deterministic SHA-256 key for the linked '
                                                               'labour delivery.',
                                        'loaded_at': 'map_maternity_baby_delivery.ADC_UPDT carried unchanged '
                                                     'from the deduplicated delivery source row. Identity '
                                                     'fan-out is collapsed without aggregating this clock; '
                                                     'the joined pregnancy spine does not contribute a load '
                                                     'timestamp. This is not the Silver refresh time.',
                                        'midwifery_place_type': 'Value describing midwifery place type for '
                                                                'the baby delivery record. It is derived '
                                                                'from bronze field '
                                                                '`PLACETYPEACTUALMIDWIFERY` in '
                                                                '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                                'Whitespace and source sentinel text are '
                                                                'retained unless the pipeline explicitly '
                                                                'normalizes them; null means no value was '
                                                                'supplied.',
                                        'patient_event_key': 'Deterministic event key derived from source '
                                                             'identifiers; retained as a stable join key.',
                                        'person_id': 'Maternal Millennium person identifier, exposed as '
                                                     'BIGINT. Silver prefers Person_ID from the linked '
                                                     'pregnancy spine, falling back to the MSDS adapter '
                                                     'PERSON_ID only when its source-row group has one '
                                                     'distinct person identifier. Null if neither yields an '
                                                     "identifier. This is not the baby's identifier; "
                                                     'baby_person_id is separate.',
                                        'phenotypic_sex': 'Value describing phenotypic sex for the baby '
                                                          'delivery record. It is derived from bronze field '
                                                          '`PERSONPHENSEX` in '
                                                          '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                          'Whitespace and source sentinel text are retained '
                                                          'unless the pipeline explicitly normalizes them; '
                                                          'null means no value was supplied.',
                                        'pregnancy_id': 'Source-system identifier for the pregnancy '
                                                        'associated with each baby delivery record. It is '
                                                        'derived from bronze field `PREGNANCY_ID_PARSED` in '
                                                        '`4_prod.bronze.map_maternity_baby_delivery`. Its '
                                                        'uniqueness is limited to the originating source '
                                                        'namespace; null means no identifier was supplied.',
                                        'pregnancy_orphan_ind': 'Unique pregnancy episode identifier.',
                                        'pregnancy_outcome': 'Value describing pregnancy outcome for the '
                                                             'baby delivery record. It is derived from '
                                                             'bronze field `PREGOUTCOME` in '
                                                             '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                             'Whitespace and source sentinel text are '
                                                             'retained unless the pipeline explicitly '
                                                             'normalizes them; null means no value was '
                                                             'supplied.',
                                        'record_status': 'Literal active for every retained MSDS '
                                                         'baby-delivery row. This is not derived from source '
                                                         'presence, pregnancy outcome or infant survival; it '
                                                         'does not establish that a source record has never '
                                                         'been superseded or deleted.',
                                        'record_status_effective_from': 'map_maternity_baby_delivery.PERSONBIRTHDATETIMEBABY_CLEAN '
                                                                        'carried unchanged as the history '
                                                                        "start. This is the baby's recorded "
                                                                        'birth time, not an independently '
                                                                        'observed row-status change; a '
                                                                        'missing source value remains null.',
                                        'record_status_effective_to': 'Always NULL as a TIMESTAMP in the '
                                                                      'baby-delivery projection. The '
                                                                      'pipeline supplies no row-status end '
                                                                      'boundary and does not substitute '
                                                                      'discharge, death or ingestion '
                                                                      'timestamps.',
                                        'skin_to_skin_ind': 'Indicator of whether skin to skin applies to '
                                                            'the baby delivery record. It is derived from '
                                                            'bronze field `SKINTOSKINCONTACT1HOURIND` in '
                                                            '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                            'Null means the source did not state the '
                                                            'indicator and must not be interpreted as false.',
                                        'source_code': 'Code supplied by the originating source system for '
                                                       'the represented concept for each baby delivery '
                                                       'record. It is derived from bronze field '
                                                       '`DELIVERYMETHODCODE` in '
                                                       '`4_prod.bronze.map_maternity_baby_delivery`. Source '
                                                       'code meanings and sentinel values are retained '
                                                       'unless the pipeline explicitly maps them; null means '
                                                       'no code was supplied.',
                                        'source_coding_system': 'Coding system or source namespace in which '
                                                                'the source code is defined for each baby '
                                                                'delivery record. It is produced by the '
                                                                'silver transformation and has no direct '
                                                                'bronze-column lineage entry. Source code '
                                                                'meanings and sentinel values are retained '
                                                                'unless the pipeline explicitly maps them; '
                                                                'null means no code was supplied.',
                                        'source_display': 'Human-readable label supplied by the source '
                                                          'system for the source code for each baby delivery '
                                                          'record. It is derived from bronze field '
                                                          '`DELIVERYMETHODCODE` in '
                                                          '`4_prod.bronze.map_maternity_baby_delivery`. '
                                                          'Whitespace and source sentinel text are retained '
                                                          'unless the pipeline explicitly normalizes them; '
                                                          'null means no value was supplied.',
                                        'source_feed': 'Originating data feed responsible for the record for '
                                                       'each baby delivery record. It is produced by the '
                                                       'silver transformation and has no direct '
                                                       'bronze-column lineage entry. Whitespace and source '
                                                       'sentinel text are retained unless the pipeline '
                                                       'explicitly normalizes them; null means no value was '
                                                       'supplied.',
                                        'source_link_status': 'Processing or clinical status of source link '
                                                              'for the baby delivery record. It is derived '
                                                              'from bronze field `PERSON_ID` in '
                                                              '`4_prod.bronze.map_maternity_baby_delivery`, '
                                                              'selected as the provenance anchor from 2 '
                                                              'recorded bronze source fields. Whitespace and '
                                                              'source sentinel text are retained unless the '
                                                              'pipeline explicitly normalizes them; null '
                                                              'means no value was supplied.',
                                        'source_row_hash': 'MSDS ROW_HASH supplied by the source; evidence '
                                                           'for the exception where no durable baby-delivery '
                                                           'row id exists.',
                                        'source_update_timestamp': 'map_maternity_baby_delivery.RECORD_UPDATED_DT '
                                                                   'carried unchanged from the deduplicated '
                                                                   'delivery source row. This is not the '
                                                                   'pregnancy-spine update clock or Silver '
                                                                   'refresh time; a missing source timestamp '
                                                                   'remains null.',
                                        'spine_person_mismatch_ind': 'Unique MAT person identifier for the '
                                                                     'mother.',
                                        'subject_id_system': 'Unique MAT person identifier for the mother.',
                                        'subject_key': 'Deterministic SHA-256 over the strongest source '
                                                       'identifier. Not salted, not secret; a stable join '
                                                       'key across feeds where person_id is unresolved.',
                                        'vip_ind': 'Indicator that the source record carries VIP handling '
                                                   'status for each baby delivery record. It is produced by '
                                                   'the silver transformation and has no direct '
                                                   'bronze-column lineage entry. Null means the source did '
                                                   'not state the indicator and must not be interpreted as '
                                                   'false.',
                                        'withheld_identity_ind': 'Indicator that the source identity was '
                                                                 'deliberately withheld for each baby '
                                                                 'delivery record. It is produced by the '
                                                                 'silver transformation and has no direct '
                                                                 'bronze-column lineage entry. Null means '
                                                                 'the source did not state the indicator and '
                                                                 'must not be interpreted as false.'},
                            'table': 'One MSDS baby-delivery row with mother identity re-derived through '
                                     'pregnancy.'}}

# INSR_R4_SILVER_V1 (module_list): generated by r4/release/gen_silver_components.py; edit the generator, not this.
BABY_DELIVERY_PUBLIC_COLUMNS = list(BABY_DELIVERY_PUBLIC_COLUMNS) + ['identity_status']  # decision 1: contract columns, additions last
# COREFIX_20261124 WS6: decoded delivery method and typed gestation (additions last).
BABY_DELIVERY_PUBLIC_COLUMNS = BABY_DELIVERY_PUBLIC_COLUMNS + ['delivery_method_display', 'gestation_length_days', 'gestation_length_weeks']

# MSDS_DECODE_20261128: NHS descriptions of the coded MSDS items (and three items bronze lands that silver did not
# publish). The expressions are in journey._baby_delivery_canonical; additions last.
_MSDS_DECODE_COLUMNS = ['pregnancy_outcome_display',
 'phenotypic_sex_display',
 'first_feed_display',
 'birth_setting_display',
 'fetus_presentation',
 'fetus_presentation_display',
 'baby_ethnic_category',
 'baby_ethnic_category_display']
BABY_DELIVERY_SOURCE_COLUMNS = list(BABY_DELIVERY_SOURCE_COLUMNS) + _MSDS_DECODE_COLUMNS
BABY_DELIVERY_PUBLIC_COLUMNS = list(BABY_DELIVERY_PUBLIC_COLUMNS) + _MSDS_DECODE_COLUMNS
COMMENTS['clinical_baby_delivery']['columns'].update({'baby_ethnic_category': 'MSDS ETHNIC CATEGORY (BABY) (M401060) national code as submitted (bronze '
                         'ETHNICCATEGORYBABY); its description is in the matching _display column.',
 'baby_ethnic_category_display': 'NHS Data Dictionary description of baby_ethnic_category (ETHNIC CATEGORY '
                                 '(BABY), MSDS M401060), from 3_lookup.omop.value_set_release (MSDS TOS '
                                 'v2.0.31, 15-02-2023); NULL when the code is not in that list.',
 'birth_setting_display': 'NHS Data Dictionary description of birth_setting (MATERNITY CARE SETTING (ACTUAL '
                          'PLACE OF BIRTH), MSDS M401180), from 3_lookup.omop.value_set_release (MSDS TOS '
                          'v2.0.31, 15-02-2023); NULL when the code is not in that list.',
 'fetus_presentation': 'MSDS PRESENTATION OF FETUS AT ONSET OF LABOUR OR DELIVERY (M401130) national code as '
                       'submitted (bronze FETUSPRESENTATION); its description is in the matching _display '
                       'column.',
 'fetus_presentation_display': 'NHS Data Dictionary description of fetus_presentation (PRESENTATION OF FETUS '
                               'AT ONSET OF LABOUR OR DELIVERY, MSDS M401130), from '
                               '3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); NULL when '
                               'the code is not in that list.',
 'first_feed_display': 'NHS Data Dictionary description of first_feed_code (BABY FIRST FEED BREAST MILK '
                       'INDICATION CODE, MSDS M401210), from 3_lookup.omop.value_set_release (MSDS TOS '
                       'v2.0.31, 15-02-2023); NULL when the code is not in that list.',
 'phenotypic_sex_display': 'NHS Data Dictionary description of phenotypic_sex (PERSON PHENOTYPIC SEX, MSDS '
                           'M401050), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, 15-02-2023); '
                           'NULL when the code is not in that list.',
 'pregnancy_outcome_display': 'NHS Data Dictionary description of pregnancy_outcome (PREGNANCY OUTCOME, MSDS '
                              'M401040), from 3_lookup.omop.value_set_release (MSDS TOS v2.0.31, '
                              '15-02-2023); NULL when the code is not in that list.'})
