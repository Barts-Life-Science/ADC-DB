"""MARKUP_NORMALISE_V1 (2026-12-01): which published silver text columns are converted to plain text.

silver_core.table_spec.declare applies silver_markup_text.plain_text_columns(df, MARKUP_TEXT_COLUMNS[name]) to the
output of every dataset listed here, after the builder (and its value policy) ran. So:
  - internal joins, keys and hashes inside the builder still see the source value;
  - downstream silver tables and gold read the plain text.
text_document is not listed: its hygiene step converts document_text, document_text_anonymised, title and
source_parent_title itself, before text_sha256/text_length are computed.

Source: the 2026-12-01 markup scan of every silver/gold STRING column (8_dev.markup_scan.column_hits; RTF, HL7 v2
escapes, HTML tags/entities, XML, C0 controls). Left out on purpose:
  - identifiers and join inputs (con_mrn, mother_identifier, con_tel1, reference_concept_map.source_display,
    presenting complaint complaint_text_normalised, community care source_clinical_term): changing them would move
    keys or mapping lookups;
  - person-name/address fields of safety participants and spine_person: identifiers stay as the source holds them.
A column missing from a dataset's output is skipped, so a later column rename cannot fail a refresh.
"""

MARKUP_TEXT_COLUMNS = {
    # documents and reports
    "clinical_imaging_report_link": ("report_text_anonymised",),
    "text_safety_document": ("document_text", "document_text_anonymised", "text", "anon_text"),
    "clinical_imaging_exam": (
        "request_clinical_question", "request_clinical_question_anonymised",
        "request_clinical_history", "request_clinical_history_anonymised",
        "request_clinical_question_exam_segment", "request_clinical_question_exam_segment_anonymised",
        "request_clinical_history_exam_segment", "request_clinical_history_exam_segment_anonymised",
    ),
    "clinical_specimen": ("clinical_details",),
    # results and findings (HL7 \.br\ \T\ \R\ escapes in lab comments)
    "clinical_pathology_result": ("value_text", "result_source_display"),
    "clinical_clinical_finding": ("value_text", "value_source_display", "value_display"),
    "clinical_form_response": ("response_value_text", "answer_source_display", "response_coding_display"),
    # medication and chemotherapy free text
    "clinical_medication_order": ("clinical_display_line", "order_detail_display_line"),
    "clinical_medication_order_detail": ("value_text",),
    "clinical_cancer_drug_administration": ("special_instructions", "administration_comment", "expiry_date_text"),
    "clinical_cancer_treatment": ("indication", "regimen_name"),
    # comments, reasons and incident text
    "clinical_referral": ("referral_comments", "referral_reason", "ers_referral_comments", "ers_referral_reason"),
    "clinical_elective_access_entry": ("comments",),
    "clinical_pending_movement": ("transaction_reason", "anon_transaction_reason"),
    "clinical_tracking_location_stay": ("anon_tracking_reason_comment", "tracking_reason_comment",
                                        "location_display", "loc_bed_display"),
    "clinical_research_enrollment": ("removal_reason_text", "off_treatment_reason_text"),
    "clinical_registry_coronary_procedure": ("pre_m_admission_history",),
    "clinical_safety_incident": ("inc_name", "inc_reportedby", "inc_repname"),
    "clinical_safety_incident_participant": ("con_jobtitle",),
    "clinical_presenting_complaint": ("source_text", "source_display", "complaint_source_display"),
    # NUL-padded code meanings and displays
    "clinical_appointment_action": ("ver_status_meaning", "req_action_meaning", "reason_meaning"),
    "spine_encounter": ("status_display", "reason_for_visit"),
    "spine_episode": ("episode_display",),
    "spine_location_stay": ("bed_display",),
    "clinical_tracking_episode": ("parent_entity_name",),
    "reference_practitioner": ("name",),
}
