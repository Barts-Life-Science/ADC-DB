"""Gold specialist.device_product: 6 dataset(s). DEVICE_PRODUCT_V1 (release CC/DeviceProduct_20261130, 2026-11-30).

- datasets: _qc_reference_device_product, reference_device_product,
            _qc_reference_device_exposure_product, reference_device_exposure_product,
            _qc_clinical_theatre_device, clinical_theatre_device

Quality-controlled twins of the silver device product tables (silver specialist/device_product.py). Not in
views/gold_tiers.TIERS, so gold_single_copy.declare_all registers each twin and public MV through gold_spec.declare.
Patient-level tables follow the C0 person-scope ruling (persons with no encounter and no clinical data leave gold)
and null orphan encounter pointers.
"""

from gold_core.gold_core import _n, spark
from gold_core.gold_spec import DatasetCollector, GoldRules, QcBinding, activate, finalise

GOLD_SPECS = []
dp = DatasetCollector(GOLD_SPECS)
activate(dp)


def _cols(names):
    """Plain pass-through select expressions."""
    return [f"`{c}` AS `{c}`" for c in names]


# ==== journey_reference.device_product (product level, no patient data) ====
REFERENCE_DEVICE_PRODUCT_COLUMNS = [
    "device_product_key", "product_source", "product_resolution", "primary_di", "device_use_type",
    "is_medical_device", "device_type", "brand_name", "brand_name_source", "device_description",
    "registry_device_description", "catalog_number", "manufacturer_name", "manufacturer_source",
    "canonical_manufacturer", "parent_company", "primary_material", "is_implantable", "is_implantable_source",
    "is_active", "is_software", "fda_class", "fda_class_source", "eu_class", "fda_medical_specialty",
    "fda_medical_specialty_source", "mhra_medical_specialty", "ema_medical_specialty", "emdn_code", "emdn_category",
    "gmdn_code", "gmdn_category", "gmdn_source", "is_single_use", "mri_safety_status", "contains_latex", "is_sterile",
    "is_kit", "is_combination_product", "device_omop_concept_id", "device_omop_concept_name", "cls_route",
    "llm_confidence", "llm_model", "llm_opus_rechecked", "llm_prompt_version", "registry_release", "n_exposures",
    "n_persons", "first_exposure_datetime", "last_exposure_datetime", "build_version",
]
REFERENCE_DEVICE_PRODUCT_SELECT = _cols(REFERENCE_DEVICE_PRODUCT_COLUMNS)
REFERENCE_DEVICE_PRODUCT_MANDATORY_RULES = {
    "gold.reference.device_product.device_product_key.present": "`device_product_key` IS NOT NULL",
}


@dp.materialized_view(name=_n("gold_qc._reference_device_product"), refresh_policy="auto")
@dp.expect_all_or_drop(REFERENCE_DEVICE_PRODUCT_MANDATORY_RULES)
def _gold_qc_reference_device_product():
    """Quality-controlled twin of journey_reference.device_product."""
    return _qc("reference_device_product", REFERENCE_DEVICE_PRODUCT_SELECT)


@dp.materialized_view(name=_n("gold_reference.device_product"), table_properties={"quality": "gold"},
                      refresh_policy="auto")
def gold_reference_device_product():
    """Public twin of reference_device_product."""
    return spark.read.table(_n("gold_qc._reference_device_product")).selectExpr(*REFERENCE_DEVICE_PRODUCT_SELECT)


# ==== journey_reference.device_exposure_product ====
REFERENCE_DEVICE_EXPOSURE_PRODUCT_COLUMNS = [
    "exposure_source", "exposure_key", "person_id", "encounter_id", "exposure_datetime", "device_product_key",
    "product_resolution", "device_use_type", "source_description", "source_manufacturer", "source_catalogue",
    "build_version",
]
REFERENCE_DEVICE_EXPOSURE_PRODUCT_SELECT = _cols(REFERENCE_DEVICE_EXPOSURE_PRODUCT_COLUMNS)
REFERENCE_DEVICE_EXPOSURE_PRODUCT_PERSON_SCOPE_RULES = {
    "gold.reference.device_exposure_product.person_id.person_in_scope": "`_qc_person_in_scope`",
}
REFERENCE_DEVICE_EXPOSURE_PRODUCT_ORPHAN_RULES = {
    "gold.reference.device_exposure_product.encounter_id.orphan_nulled": "NOT COALESCE(`_qc_encounter_id_orphan`, FALSE)",
}


@dp.materialized_view(name=_n("gold_qc._reference_device_exposure_product"), refresh_policy="auto")
@dp.expect_all_or_drop(REFERENCE_DEVICE_EXPOSURE_PRODUCT_PERSON_SCOPE_RULES)
@dp.expect_all(REFERENCE_DEVICE_EXPOSURE_PRODUCT_ORPHAN_RULES)
def _gold_qc_reference_device_exposure_product():
    """Quality-controlled twin of journey_reference.device_exposure_product."""
    return _qc("reference_device_exposure_product", REFERENCE_DEVICE_EXPOSURE_PRODUCT_SELECT, fk_columns=["encounter_id"])


@dp.materialized_view(name=_n("gold_reference.device_exposure_product"), table_properties={"quality": "gold"},
                      cluster_by=["person_id"], refresh_policy="auto")
def gold_reference_device_exposure_product():
    """Public twin of reference_device_exposure_product."""
    return spark.read.table(_n("gold_qc._reference_device_exposure_product")).selectExpr(
        *REFERENCE_DEVICE_EXPOSURE_PRODUCT_SELECT)


# ==== journey_clinical.theatre_device ====
CLINICAL_THEATRE_DEVICE_COLUMNS = [
    "patient_event_key", "theatre_device_key", "person_id", "encounter_id", "parent_event_id", "event_datetime",
    "event_datetime_local", "documentation_section", "device_kind", "device_use_type", "descriptor",
    "descriptor_extra", "product_number", "batch_number", "size", "body_site", "tray_number", "sterilisation_batch",
    "unit_number", "loan_item", "mode", "setting", "collection_device", "secured_with", "retention", "comments",
    "device_product_key", "source_field_count", "source_event_ids_json", "build_version",
]
CLINICAL_THEATRE_DEVICE_SELECT = _cols(CLINICAL_THEATRE_DEVICE_COLUMNS)
CLINICAL_THEATRE_DEVICE_PERSON_SCOPE_RULES = {
    "gold.clinical.theatre_device.person_id.person_in_scope": "`_qc_person_in_scope`",
}
CLINICAL_THEATRE_DEVICE_ORPHAN_RULES = {
    "gold.clinical.theatre_device.encounter_id.orphan_nulled": "NOT COALESCE(`_qc_encounter_id_orphan`, FALSE)",
}


@dp.materialized_view(name=_n("gold_qc._clinical_theatre_device"), refresh_policy="auto")
@dp.expect_all_or_drop(CLINICAL_THEATRE_DEVICE_PERSON_SCOPE_RULES)
@dp.expect_all(CLINICAL_THEATRE_DEVICE_ORPHAN_RULES)
def _gold_qc_clinical_theatre_device():
    """Quality-controlled twin of journey_clinical.theatre_device."""
    return _qc("clinical_theatre_device", CLINICAL_THEATRE_DEVICE_SELECT, fk_columns=["encounter_id"])


@dp.materialized_view(name=_n("gold_clinical.theatre_device"), table_properties={"quality": "gold"},
                      cluster_by=["person_id", "event_datetime"], refresh_policy="auto")
def gold_clinical_theatre_device():
    """Public twin of clinical_theatre_device."""
    return spark.read.table(_n("gold_qc._clinical_theatre_device")).selectExpr(*CLINICAL_THEATRE_DEVICE_SELECT)


RULES = {
    'reference_device_product': GoldRules(table='reference_device_product', select=REFERENCE_DEVICE_PRODUCT_SELECT,
                                          mandatory=REFERENCE_DEVICE_PRODUCT_MANDATORY_RULES),
    'reference_device_exposure_product': GoldRules(table='reference_device_exposure_product',
                                                   select=REFERENCE_DEVICE_EXPOSURE_PRODUCT_SELECT,
                                                   person_scope=REFERENCE_DEVICE_EXPOSURE_PRODUCT_PERSON_SCOPE_RULES),
    'clinical_theatre_device': GoldRules(table='clinical_theatre_device', select=CLINICAL_THEATRE_DEVICE_SELECT,
                                         person_scope=CLINICAL_THEATRE_DEVICE_PERSON_SCOPE_RULES),
}
_rules = QcBinding(RULES)
_qc = _rules._qc

finalise()

# Column comments: the silver module's text (same columns), applied to both twin and public tables.
COMMENTS = {}
