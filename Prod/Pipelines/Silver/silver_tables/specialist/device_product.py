"""Silver specialist.device_product: 3 dataset(s). DEVICE_PRODUCT_V1 (release CC/DeviceProduct_20261130, 2026-11-30).

- datasets: reference_device_product, reference_device_exposure_product, clinical_theatre_device

Device products for the OMOP Device Extension (DEVICE_METADATA draft) and PMS:
- reference_device_product: one row per device product (no patient data) in DEVICE_METADATA shape with the source
  of every field (registry GUDID/FDA > source/rule > LLM), from 3_lookup.device_product.product_metadata.
- reference_device_exposure_product: every device exposure (implant form event, MediConnect device, theatre device)
  linked to its product; join it to reference_device_mapping (source_event_id), clinical_device (mc_device_id) or
  clinical_theatre_device (theatre_device_key) through exposure_key.
- clinical_theatre_device: SurgiNet perioperative devices at device grain (drains, catheters, instrument trays,
  equipment, diathermy, tourniquets, closures, dressings, packing, drains/tubes, high-cost items, pacing wires).
All three are built weekly by Bronze/device_product_pipeline; this module only shapes them.
"""

import pyspark.sql.functions as F
from silver_core.journey_core import _n, read_source, stable_id

from silver_core.table_spec import (TableCollector, ValuePolicy, activate, finalise)

SPECS = []
COLLECT = TableCollector(SPECS)
activate(COLLECT)
materialized_view = COLLECT.materialized_view
dp = COLLECT

SRC_PRODUCT_METADATA = "3_lookup.device_product.product_metadata"
SRC_EXPOSURE_PRODUCT = "4_prod.bronze.map_device_exposure_product"
SRC_THEATRE_DEVICE = "4_prod.bronze.map_theatre_device"


@materialized_view(name=_n("journey_reference.device_product"), refresh_policy="auto")
def device_product():
    # One row per device product with DEVICE_METADATA fields and their sources (product-level, no patient data).
    s = read_source(SRC_PRODUCT_METADATA)
    return s.select(
        F.col("product_key").alias("device_product_key"),
        "product_source", "product_resolution", "primary_di", "device_use_type",
        "is_medical_device", "device_type",
        "brand_name", "brand_name_source", "device_description", "registry_device_description", "catalog_number",
        "manufacturer_name", "manufacturer_source", "canonical_manufacturer", "parent_company",
        "primary_material", "is_implantable", "is_implantable_source", "is_active", "is_software",
        "fda_class", "fda_class_source", "eu_class", "fda_medical_specialty", "fda_medical_specialty_source",
        "mhra_medical_specialty", "ema_medical_specialty", "emdn_code", "emdn_category",
        "gmdn_code", "gmdn_category", "gmdn_source",
        "is_single_use", "mri_safety_status", "contains_latex", "is_sterile", "is_kit", "is_combination_product",
        F.col("snomed_concept_id").cast("bigint").alias("device_omop_concept_id"),
        F.col("snomed_concept_name").alias("device_omop_concept_name"),
        "cls_route", "llm_confidence", "llm_model", "llm_opus_rechecked", "llm_prompt_version", "registry_release",
        "n_exposures", "n_persons",
        F.col("first_exposure_dt_tm").alias("first_exposure_datetime"),
        F.col("last_exposure_dt_tm").alias("last_exposure_datetime"),
        "build_version",
    )


@materialized_view(name=_n("journey_reference.device_exposure_product"), cluster_by=["person_id"], refresh_policy="auto")
def device_exposure_product():
    # Every device exposure linked to its product, with how the product was resolved.
    s = read_source(SRC_EXPOSURE_PRODUCT)
    return s.select(
        F.col("EXPOSURE_SOURCE").alias("exposure_source"),
        F.col("EXPOSURE_KEY").alias("exposure_key"),
        F.col("PERSON_ID").cast("bigint").alias("person_id"),
        F.col("ENCNTR_ID").cast("bigint").alias("encounter_id"),
        F.col("EXPOSURE_DT_TM").alias("exposure_datetime"),
        F.col("DEVICE_PRODUCT_KEY").alias("device_product_key"),
        F.col("PRODUCT_RESOLUTION").alias("product_resolution"),
        F.col("DEVICE_USE_TYPE").alias("device_use_type"),
        F.col("SOURCE_DESCRIPTION").alias("source_description"),
        F.col("SOURCE_MANUFACTURER").alias("source_manufacturer"),
        F.col("SOURCE_CATALOGUE").alias("source_catalogue"),
        F.col("BUILD_VERSION").alias("build_version"),
    )


@materialized_view(name=_n("journey_clinical.theatre_device"), cluster_by=["person_id", "event_datetime"],
                   refresh_policy="auto")
def theatre_device():
    # One row per SurgiNet perioperative device, with its product key.
    s = read_source(SRC_THEATRE_DEVICE).alias("s")
    link = (read_source(SRC_EXPOSURE_PRODUCT).where(F.col("EXPOSURE_SOURCE") == "periop")
            .select(F.col("EXPOSURE_KEY").alias("_link_key"), F.col("DEVICE_PRODUCT_KEY").alias("_product_key")))
    d = s.join(link, s.THEATRE_DEVICE_KEY == F.col("_link_key"), "left")
    return d.select(
        stable_id("theatre_device:surginet", s.THEATRE_DEVICE_KEY).alias("patient_event_key"),
        s.THEATRE_DEVICE_KEY.alias("theatre_device_key"),
        s.PERSON_ID.cast("bigint").alias("person_id"),
        s.ENCNTR_ID.cast("bigint").alias("encounter_id"),
        s.PARENT_EVENT_ID.cast("string").alias("parent_event_id"),
        s.EVENT_DT_TM.alias("event_datetime"),
        s.EVENT_DT_TM_LOCAL.alias("event_datetime_local"),
        s.SECTION.alias("documentation_section"),
        s.DEVICE_KIND.alias("device_kind"),
        s.DEVICE_USE_TYPE.alias("device_use_type"),
        s.DESCRIPTOR.alias("descriptor"),
        s.DESCRIPTOR_EXTRA.alias("descriptor_extra"),
        s.PRODUCT_NUMBER.alias("product_number"),
        s.BATCH_NUMBER.alias("batch_number"),
        s.SIZE.alias("size"),
        s.BODY_SITE.alias("body_site"),
        s.TRAY_NUMBER.alias("tray_number"),
        s.STERILISATION_BATCH.alias("sterilisation_batch"),
        s.UNIT_NUMBER.alias("unit_number"),
        s.LOAN_ITEM.alias("loan_item"),
        s.MODE.alias("mode"),
        s.SETTING.alias("setting"),
        s.COLLECTION_DEVICE.alias("collection_device"),
        s.SECURED_WITH.alias("secured_with"),
        s.RETENTION.alias("retention"),
        s.COMMENTS.alias("comments"),
        F.col("_product_key").alias("device_product_key"),
        s.SOURCE_FIELD_COUNT.cast("int").alias("source_field_count"),
        F.to_json(s.SOURCE_EVENT_IDS).alias("source_event_ids_json"),
        s.BUILD_VERSION.alias("build_version"),
    )


VALUE_POLICIES = {}
WRAP_POLICY = set()
finalise(SPECS, VALUE_POLICIES, WRAP_POLICY)


COMMENTS = {
    'reference_device_product': {
        'table': 'One row per device product (no patient data) in OMOP DeviceExtension DEVICE_METADATA shape '
                 '(draft @c8eb052) plus proposed extras, each LLM or registry field with its source. Precedence: '
                 'registry (GUDID 2026-11-02 + FDA classification) > source record or rule > LLM classification '
                 '(Claude Sonnet 5.5, Opus 5.5 re-check of low confidence; MedicalDeviceClassifier@88c876e contract). '
                 'Built weekly by Bronze/device_product_pipeline. DEVICE_PRODUCT_V1.',
        'columns': {
            'device_product_key': 'Product key: gudid:<primary DI> (UDI or catalogue+manufacturer resolved in GUDID, '
                                  'or a verified bronze GUDID match), cat:<manufacturer>|<catalogue>, '
                                  'desc:<manufacturer>|<description>, mc:<manufacturer>|<model> (MediConnect) or '
                                  'periop:<device kind>|<product number or descriptor> (theatre).',
            'product_source': 'Where the product was recorded: implant_form, mediconnect or periop (theatre nursing record).',
            'product_resolution': 'How the product was resolved: udi_gudid, catalogue_manufacturer_gudid, '
                                  'bronze_map_gudid_verified, source_catalogue, source_description, source_model, '
                                  'source_product_number, source_descriptor or device_kind_only.',
            'primary_di': 'GUDID primary device identifier when the product resolved in GUDID; null otherwise.',
            'device_use_type': 'implanted, single_use_procedural, reusable_instrument or capital_equipment (rule from '
                               'where the exposure was recorded).',
            'is_medical_device': 'yes / no (LLM): no for medicines, fluids, antiseptics and non-device entries.',
            'device_type': 'Short LLM description of what the product is (3-6 words).',
            'brand_name': 'Commercial brand: GUDID brandName when resolved, else brand named in the text (LLM); null when none is evident.',
            'brand_name_source': 'registry_gudid or llm.',
            'device_description': 'Most common description recorded at Barts for this product (implant form text, '
                                  'MediConnect model, theatre descriptor).',
            'registry_device_description': 'GUDID deviceDescription when the product resolved in GUDID.',
            'catalog_number': 'Catalogue / reference number: GUDID (catalogNumber, else versionModelNumber) when resolved, else as recorded.',
            'manufacturer_name': 'Manufacturer: GUDID companyName when resolved, else the canonical manufacturer, else as recorded.',
            'manufacturer_source': 'registry_gudid, llm_<model> (canonical name), rule_gudid_company_key, rule_normalised_cluster or source_ehr.',
            'canonical_manufacturer': 'Commonly known manufacturer name after rule + LLM normalisation of the recorded spelling.',
            'parent_company': 'Ultimate parent group of the canonical manufacturer (LLM), e.g. Johnson & Johnson for DePuy Synthes.',
            'primary_material': 'Primary structural or patient-contacting material (LLM); null when not determinable.',
            'is_implantable': 'yes / no: yes for implant-form and MediConnect products unless the LLM says no with high '
                              'confidence; else GUDID GMDN implantable flag; else LLM.',
            'is_implantable_source': 'source_implant_record, llm_override_of_source, registry_gudid or llm.',
            'is_active': 'yes / no: relies on a power source or is software (LLM).',
            'is_software': 'yes / no: standalone software as a medical device (LLM).',
            'fda_class': 'US FDA class 1/2/3 (U, N, f possible from registry): GUDID product code via FDA classification '
                         '(highest risk when several), else LLM.',
            'fda_class_source': 'registry_gudid_fda_classification or llm.',
            'eu_class': 'EU/UK MDR class I, IIa, IIb, III or IVDR A-D (LLM). Regime (MDD vs MDR) not derived.',
            'fda_medical_specialty': 'FDA review panel as DeviceExtension allowed value: registry product code panel, else LLM.',
            'fda_medical_specialty_source': 'registry_gudid_fda_classification or llm.',
            'mhra_medical_specialty': 'MHRA specialty grouping (LLM); Other when none fits.',
            'ema_medical_specialty': 'EMA device expert panel (LLM); Other when none fits.',
            'emdn_code': 'EMDN code: always null (needs EUDAMED / the EMDN code list, not held).',
            'emdn_category': 'EMDN level-1 category letter and name (LLM).',
            'gmdn_code': 'GMDN code(s): GUDID (sorted, "; ") when resolved, else bronze text-inferred GMDN.',
            'gmdn_category': 'GMDN preferred term(s) aligned with gmdn_code.',
            'gmdn_source': 'registry_gudid or text_inferred_<bronze mapping layer>.',
            'is_single_use': 'yes / no from GUDID singleUse; null when not resolved in GUDID.',
            'mri_safety_status': 'GUDID MRISafetyStatus; null when not resolved in GUDID.',
            'contains_latex': 'yes / no from GUDID labeledContainsNRL / labeledNoNRL.',
            'is_sterile': 'yes / no from GUDID deviceSterile.',
            'is_kit': 'yes / no from GUDID deviceKit.',
            'is_combination_product': 'yes / no from GUDID deviceCombinationProduct.',
            'device_omop_concept_id': 'Most common standard OMOP device concept from bronze map_device_mapping (implants only).',
            'device_omop_concept_name': 'Name of device_omop_concept_id.',
            'cls_route': 'How the LLM classification was reached: cls_key (per cleaned description + manufacturer), '
                         'theatre_kind (once per device kind) or theatre_value (once per picklist value).',
            'llm_confidence': 'Model self-reported confidence: high, medium or low.',
            'llm_model': 'Model that produced the final classification (claude-sonnet-5-5 or claude-opus-5-5).',
            'llm_opus_rechecked': 'True when Sonnet was low-confidence and Opus answered instead.',
            'llm_prompt_version': 'Prompt version (devcls-2026-11-30.2 = MedicalDeviceClassifier@88c876e + Barts addendum).',
            'registry_release': 'GUDID release used (GUDID_20261102) when the product resolved in GUDID.',
            'n_exposures': 'Number of device exposures recorded for this product.',
            'n_persons': 'Number of distinct persons with an exposure to this product.',
            'first_exposure_datetime': 'Earliest exposure time recorded for this product.',
            'last_exposure_datetime': 'Latest exposure time recorded for this product.',
            'build_version': 'Bronze/device_product_pipeline build version that produced the row.',
        },
    },
    'reference_device_exposure_product': {
        'table': 'Every device exposure (implant form event, MediConnect device, theatre device) linked to its '
                 'product in reference_device_product. Join to reference_device_mapping.source_event_id '
                 '(implant_form), clinical_device.mc_device_id (mediconnect) or clinical_theatre_device.theatre_device_key '
                 '(periop) on exposure_key. DEVICE_PRODUCT_V1.',
        'columns': {
            'exposure_source': 'implant_form, mediconnect or periop.',
            'exposure_key': 'Source key of the exposure: implant EVENT_ID, MediConnect MC_DEVICE_ID or theatre_device_key.',
            'person_id': 'Native Millennium PERSON_ID as BIGINT.',
            'encounter_id': 'Native Millennium ENCNTR_ID as BIGINT when available.',
            'exposure_datetime': 'Implant time, MediConnect implant date or theatre documentation time.',
            'device_product_key': 'Product key in reference_device_product.',
            'product_resolution': 'How the product was resolved (see reference_device_product.product_resolution).',
            'device_use_type': 'implanted, single_use_procedural, reusable_instrument or capital_equipment.',
            'source_description': 'Description as recorded for this exposure.',
            'source_manufacturer': 'Manufacturer as recorded for this exposure (implant form, MediConnect).',
            'source_catalogue': 'Catalogue / model / product number as recorded for this exposure.',
            'build_version': 'Bronze/device_product_pipeline build version that produced the row.',
        },
    },
    'clinical_theatre_device': {
        'table': 'SurgiNet perioperative devices at device grain: one row per chest drain, urinary catheter, instrument '
                 'tray, theatre equipment item, diathermy, tourniquet, skin closure, dressing, packing, drain/tube, '
                 'high-cost item or pacing wire documented in theatre, folded from the per-field text events. '
                 'Text values over 100 characters are anonymised (ANON_TEXT_PUBLISH); shorter values have no '
                 'anonymised version and are as recorded. DEVICE_PRODUCT_V1.',
        'columns': {
            'patient_event_key': 'Deterministic event key (theatre_device:surginet over theatre_device_key).',
            'theatre_device_key': 'periop:<section>:<first EVENT_ID> for multi-field devices; '
                                  'periop:<section>:<EVENT_ID>:<selection> for picklist devices.',
            'person_id': 'Native Millennium PERSON_ID as BIGINT.',
            'encounter_id': 'Native Millennium ENCNTR_ID as BIGINT.',
            'parent_event_id': 'Parent perioperative document EVENT_ID.',
            'event_datetime': 'Earliest event start time of the device fields (UTC instant for Millennium).',
            'event_datetime_local': 'event_datetime in Europe/London wall-clock time.',
            'documentation_section': 'SurgiNet section: CDT, UCATH, ITD, OE, Dth, Tq, CD, Pk, DRT, HCI or Cardiac.',
            'device_kind': 'chest_drain, urinary_catheter, instrument_tray, theatre_equipment, diathermy, tourniquet, '
                           'wound_closure, wound_dressing, wound_packing, drain_tube, high_cost_item or temporary_pacing_wire.',
            'device_use_type': 'single_use_procedural, reusable_instrument or capital_equipment.',
            'descriptor': 'Device description as documented (tray description, catheter type, equipment, closure type, item).',
            'descriptor_extra': 'Additional equipment description (OE section).',
            'product_number': 'Product / catalogue number as documented (drains, catheters).',
            'batch_number': 'Batch / lot number as documented.',
            'size': 'Size as documented (French gauge, cuff size).',
            'body_site': 'Body site as documented (drain site, catheter route, pad site, tourniquet site).',
            'tray_number': 'Instrument tray number.',
            'sterilisation_batch': 'Instrument tray sterilisation batch number (decontamination traceability).',
            'unit_number': 'Equipment unit / asset number (equipment, diathermy).',
            'loan_item': 'Loan equipment flag as documented (Yes/No).',
            'mode': 'Diathermy mode as documented.',
            'setting': 'Tourniquet setting as documented.',
            'collection_device': 'Drain or catheter collection device as documented.',
            'secured_with': 'How the drain or catheter was secured.',
            'retention': 'Catheter retention as documented.',
            'comments': 'Additional comments documented with the device.',
            'device_product_key': 'Product key in reference_device_product.',
            'source_field_count': 'Number of documented fields folded into this device.',
            'source_event_ids_json': 'JSON array of the source EVENT_IDs folded into this device.',
            'build_version': 'Bronze/device_product_pipeline build version that produced the row.',
        },
    },
}
