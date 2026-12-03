# Databricks notebook source
# MAGIC %md
# MAGIC # Device Product Pipeline (DEVICE_PRODUCT_V1)
# MAGIC
# MAGIC Product-level device reference for the OMOP Device Extension (DEVICE_METADATA) and PMS, built weekly in
# MAGIC `Bronze_Pipeline_Parallel`. It runs as two tasks of this one notebook:
# MAGIC
# MAGIC * **`stage = verify`** (before `device_pipeline`): finds GUDID matches that rest on a catalogue number alone
# MAGIC   (the catalogue is unique in GUDID but the manufacturer does not match) and gives each a verdict, first by
# MAGIC   rule (our canonical manufacturer matches the GUDID company), otherwise by Claude Opus 5.5. `device_pipeline`
# MAGIC   uses a DI only once it is verified `same_product` (its DEVICE_PRODUCT_V1 gate).
# MAGIC * **`stage = build`** (after `device_pipeline`): canonical manufacturers; theatre devices at device grain;
# MAGIC   every device exposure linked to a product; the product reference with per-field provenance; LLM
# MAGIC   classification (Sonnet 5.5, Opus 5.5 re-check of low-confidence answers) of new products only.
# MAGIC
# MAGIC Layer placement (bronze/silver contract): patient-level tables in `4_prod.bronze`; product-level reference
# MAGIC and LLM caches in `3_lookup.device_product`. Every LLM answer is cached and carries model, prompt version
# MAGIC and confidence; nothing is re-asked once answered. A per-run budget (USD at Foundry list price) caps spend:
# MAGIC items over budget are left for the next run, never committed without an answer.
# MAGIC
# MAGIC Release: CC/DeviceProduct_20261130 (2026-11-30). Prompts: `3_lookup.device_product.llm_prompt`.

# COMMAND ----------

# MAGIC %pip install anthropic

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.dropdown("stage", "build", ["verify", "build"], "Stage")
dbutils.widgets.text("bronze_schema", "4_prod.bronze", "Bronze schema (patient-level outputs)")
dbutils.widgets.text("lookup_schema", "3_lookup.device_product", "Lookup schema (product reference + LLM caches)")
dbutils.widgets.text("gudid_schema", "3_lookup.devices", "GUDID / FDA reference schema")
dbutils.widgets.text("llm_budget_usd", "25", "LLM budget for this run (USD)")
dbutils.widgets.dropdown("llm_enabled", "true", ["true", "false"], "Call the LLM")

# COMMAND ----------

import concurrent.futures as cf
import json
import threading
import time

from pyspark.sql import DataFrame, functions as F

STAGE = dbutils.widgets.get("stage")
BRONZE = dbutils.widgets.get("bronze_schema")
LOOKUP = dbutils.widgets.get("lookup_schema")
GUDID = dbutils.widgets.get("gudid_schema")
LLM_BUDGET_USD = float(dbutils.widgets.get("llm_budget_usd"))
LLM_ENABLED = dbutils.widgets.get("llm_enabled") == "true"

# Sources (read-only).
SRC_IMPLANTS = "4_prod.bronze.map_implant_details"
SRC_DEVICE_MAPPING = "4_prod.bronze.map_device_mapping"
SRC_MEDICONNECT = "4_prod.bronze.mediconnect_device"
SRC_TEXT_EVENTS = "4_prod.bronze.map_text_events"
SRC_NOMEN_EVENTS = "4_prod.bronze.map_nomen_events"

# Foundry (same Azure AI resource and secret as Bronze/map_llm_gate.py).
FOUNDRY_RESOURCE = "benja-m6p4lv77-eastus2"
SECRET_SCOPE, SECRET_KEY = "adc_store", "barts_global_key"
SONNET, OPUS = "claude-sonnet-5-5", "claude-opus-5-5"
# USD per million tokens: input, cache read, cache write (5 min), output (Foundry = Anthropic list price).
PRICES = {SONNET: (2.00, 0.10, 2.50, 10.00), OPUS: (4.00, 0.20, 5.00, 20.00)}

PROMPT_VERIFY = "didv-2026-11-30.1"
PROMPT_MANUFACTURER = "mfr-2026-11-30.1"
PROMPT_CLASSIFY = "devcls-2026-11-30.2"
BUILD_VERSION = "device-product-v1-2026-11-30"

print(f"stage={STAGE} bronze={BRONZE} lookup={LOOKUP} gudid={GUDID} budget=${LLM_BUDGET_USD} llm={LLM_ENABLED}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Text normalisers (SQL functions for this session)
# MAGIC The same definitions were proven in the 2026-11-30 dev build (`8_dev.device_product`).

# COMMAND ----------

# norm_mfr: manufacturer key - upper, &/+ -> AND, punctuation stripped, legal/geographic suffix words removed.
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION norm_mfr(s STRING) RETURNS STRING
RETURN nullif(trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
         upper(coalesce(s, '')), '[&+]', ' AND '), '[^A-Z0-9 ]', ' '),
         '\\b(LTD|LIMITED|INC|INCORPORATED|LLC|GMBH|CO KG|KG|AG|SA|SAS|SRL|SPA|BV|NV|PLC|CORP|CORPORATION|CO|COMPANY|UK|USA|US|EUROPE|EU|INTERNATIONAL|INTL|THE)\\b', ' '),
         '\\s+', ' ')), '')
""")

# norm_catalogue: catalogue / product number - upper, REF/CAT/PRODUCT/FROM PACK prefixes dropped, letters+digits only.
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION norm_catalogue(s STRING) RETURNS STRING
RETURN nullif(regexp_replace(regexp_replace(upper(trim(coalesce(s, ''))),
         '^(REF|CAT(ALOGUE)?( NO)?|PRODUCT( NO| NUMBER)?|FROM PACK|PACK)[\\s:.#-]*', ''), '[^A-Z0-9]', ''), '')
""")

# norm_text: free text - upper, non-alphanumerics to space, spaces collapsed.
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION norm_text(s STRING) RETURNS STRING
RETURN nullif(trim(regexp_replace(regexp_replace(upper(coalesce(s, '')), '[^A-Z0-9]', ' '), '\\s+', ' ')), '')
""")

# cls_key: classification key v1 - sizes, N x N, units, catalogue-like codes, numbers, sides, filler and the
# product's own manufacturer words removed; remaining words de-duplicated and sorted.
spark.sql(r"""
CREATE OR REPLACE TEMPORARY FUNCTION cls_key(description STRING, mfr_words STRING) RETURNS STRING
RETURN nullif(array_join(array_sort(array_distinct(filter(
  split(regexp_replace(regexp_replace(regexp_replace(regexp_replace(
          regexp_replace(upper(coalesce(description, '')), '[^A-Z0-9.]', ' '),
          '\\b\\d+(\\.\\d+)?\\s*X\\s*\\d+(\\.\\d+)?\\s*(MM|CM)?\\b', ' '),
        '\\b\\d+(\\.\\d+)?\\s*(MM|CM|M|FR|F|CH|DEG|DEGREES|ML|CC|G|GA|IN|INCH|DEGREE|D)?\\b', ' '),
      '\\b(?=\\S*\\d\\S*\\d)\\S{5,}\\b', ' '),
    '\\.', ' '), '\\s+'),
  w -> length(w) > 0 AND w NOT RLIKE '^[0-9]+$'
       AND w NOT IN ('LEFT','RIGHT','LT','RT','L','R','BILAT','BILATERAL','SIZE','SZ','NO','X','HOLE','HOLES',
                     'OF','AND','WITH','FOR','THE','IN','ON','A','MM','CM')
       AND NOT array_contains(split(coalesce(mfr_words, ''), ' '), w)))), ' '), '')
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table writer
# MAGIC Outputs are kept as stable Delta tables (row tracking, change data feed, deletion vectors) and refreshed by a
# MAGIC keyed MERGE that rewrites only changed rows and deletes rows gone from the source, so downstream silver
# MAGIC materialized views refresh incrementally.

# COMMAND ----------

TABLE_PROPERTIES = ("'delta.enableChangeDataFeed' = 'true', 'delta.enableRowTracking' = 'true', "
                    "'delta.enableDeletionVectors' = 'true'")


def table_exists(name: str) -> bool:
    """True when the table exists (spark.catalog.tableExists is unreliable on some cluster modes)."""
    catalog, schema, table = name.split(".")
    return spark.sql(f"SELECT 1 FROM `{catalog}`.information_schema.tables "
                     f"WHERE table_schema = '{schema}' AND table_name = '{table}'").count() > 0


def merge_replace(df: DataFrame, target: str, keys: list, comment: str) -> dict:
    """Make `target` equal to `df`: insert new keys, update changed rows, delete keys no longer present."""
    value_cols = [c for c in df.columns if c not in keys]
    staged = df.withColumn("_row_hash", F.sha2(F.to_json(F.struct(*[F.col(c) for c in value_cols])), 256))
    if not table_exists(target):
        staged.limit(0).write.format("delta").saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ({TABLE_PROPERTIES})")
    spark.sql(f"COMMENT ON TABLE {target} IS {json.dumps(comment)}")
    view = "_dpv1_" + target.split(".")[-1]
    staged.createOrReplaceTempView(view)
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    spark.sql(f"""
        MERGE INTO {target} t USING {view} s ON {on}
        WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE""")
    metrics = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").select("operationMetrics").first()[0]
    print(f"  {target}: {dict(metrics)}")
    return dict(metrics)


def append_new(df: DataFrame, target: str, keys: list, comment: str) -> int:
    """Insert-only (LLM caches): add rows whose key is not yet present; never update or delete."""
    if not table_exists(target):
        df.limit(0).write.format("delta").saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ({TABLE_PROPERTIES})")
        spark.sql(f"COMMENT ON TABLE {target} IS {json.dumps(comment)}")
    new = df.dropDuplicates(keys).join(spark.read.table(target).select(*keys), keys, "left_anti")
    n = new.count()
    if n:
        new.write.format("delta").mode("append").saveAsTable(target)
    print(f"  {target}: +{n}")
    return n

# COMMAND ----------

# MAGIC %md
# MAGIC ## LLM caller (Foundry, structured output, budget guard)

# COMMAND ----------

_llm = {"client": None, "spent": 0.0, "lock": threading.Lock(), "failed_batches": 0, "last_error": None}


def llm_client():
    """Anthropic client on the Barts Foundry resource (key from the adc_store secret scope)."""
    if _llm["client"] is None:
        from anthropic import AnthropicFoundry
        _llm["client"] = AnthropicFoundry(api_key=dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY),
                                          resource=FOUNDRY_RESOURCE, max_retries=6, timeout=900.0)
    return _llm["client"]


def prompt_text(version: str) -> str:
    """System prompt text by version, from the prompt table (seeded by the release)."""
    row = spark.read.table(f"{LOOKUP}.llm_prompt").where(F.col("prompt_version") == version).first()
    assert row is not None, f"prompt {version} missing from {LOOKUP}.llm_prompt"
    return row["prompt_text"]


def _cost(model: str, usage) -> float:
    """USD for one response at list price."""
    pin, pcr, pcw, pout = PRICES[model]
    return (usage.input_tokens * pin + (usage.cache_read_input_tokens or 0) * pcr
            + (usage.cache_creation_input_tokens or 0) * pcw + usage.output_tokens * pout) / 1e6


def run_llm(model: str, effort: str, system: str, items: list, render, item_schema: dict,
            batch_size: int = 25, workers: int = 8, intro: str = "Process every numbered item:") -> dict:
    """Send items (dicts with 'id') in batches; return {id: answer}. Stops submitting at the run budget."""
    if not LLM_ENABLED or not items:
        return {}
    schema = {"type": "object", "additionalProperties": False, "required": ["items"],
              "properties": {"items": {"type": "array", "items": item_schema}}}
    batches = [items[i:i + batch_size] for i in range(0, len(items), batch_size)]
    answers, failures = {}, 0

    def one(batch):
        if _llm["spent"] >= LLM_BUDGET_USD:
            return {}
        user = intro + "\n" + "\n".join(render(n + 1, it) for n, it in enumerate(batch))
        resp = llm_client().messages.create(
            model=model, max_tokens=32000,
            system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": user}],
            output_config={"effort": effort, "format": {"type": "json_schema", "schema": schema}})
        with _llm["lock"]:
            _llm["spent"] += _cost(model, resp.usage)
        if resp.stop_reason not in ("end_turn", "stop_sequence"):
            raise RuntimeError(f"stop_reason={resp.stop_reason}")
        parsed = json.loads(next(b.text for b in resp.content if b.type == "text"))
        by_n = {r["n"]: r for r in parsed["items"]}
        return {it["id"]: by_n[n + 1] for n, it in enumerate(batch) if (n + 1) in by_n}

    with cf.ThreadPoolExecutor(workers) as ex:
        for fut in cf.as_completed([ex.submit(one, b) for b in batches]):
            try:
                answers.update(fut.result())
            except Exception as e:  # a failed batch is simply asked again next run
                failures += 1
                with _llm["lock"]:
                    _llm["failed_batches"] += 1
                    _llm["last_error"] = f"{type(e).__name__}: {str(e)[:300]}"
                print(f"  {model}: batch failed: {type(e).__name__}: {str(e)[:160]}")
    print(f"  {model}: {len(answers)}/{len(items)} answered, {failures} failed batches, run spend ${_llm['spent']:.2f}")
    return answers

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `verify`: GUDID catalogue-only matches
# MAGIC Mirrors device_pipeline's catalogue rule: the implant's catalogue key (letters+digits, upper) equals exactly one
# MAGIC GUDID DI's catalogue key, and the implant manufacturer key differs from the GUDID company key
# MAGIC (`CATALOGUE_UNIQUE_EXACT`). Each DI not yet judged gets a verdict:
# MAGIC 1. **rule**: our canonical manufacturer (`manufacturer_canonical`) and the GUDID company agree after
# MAGIC    normalisation (one contains the other, at least 5 characters) -> `same_product`;
# MAGIC 2. otherwise **Opus 5.5** compares the hospital's description/manufacturer/catalogue with the GUDID record.

# COMMAND ----------

def catalogue_only_candidates() -> DataFrame:
    """Distinct (DI, dominant hospital text) for implants whose catalogue matches exactly one GUDID DI only."""
    ident = lambda c: F.upper(F.regexp_replace(F.coalesce(c.cast("string"), F.lit("")), "[^A-Za-z0-9]", ""))
    gudid = (spark.read.table(f"{GUDID}.device")
             .select(F.col("primarydi").alias("primary_di"), ident(F.col("catalognumber")).alias("cat_key"),
                     ident(F.col("companyname")).alias("company_key"), F.col("companyname").alias("company_name"),
                     F.col("brandname").alias("brand_name"), F.col("catalognumber").alias("gudid_catalogue"),
                     F.col("versionmodelnumber").alias("gudid_model"), F.col("devicedescription").alias("gudid_description"))
             .where(F.col("cat_key") != ""))
    unique_cat = gudid.groupBy("cat_key").agg(F.countDistinct("primary_di").alias("n_di")).where("n_di = 1")
    implants = (spark.read.table(SRC_IMPLANTS)
                .select("IMPLANT_DESCRIPTION", "MANUFACTURER", "CATALOGUE_NUMBER",
                        ident(F.col("CATALOGUE_NUMBER")).alias("cat_key"),
                        ident(F.col("MANUFACTURER")).alias("mfr_key"))
                .where(F.col("cat_key") != ""))
    joined = (implants.join(unique_cat, "cat_key").join(gudid, "cat_key")
              .where(F.col("mfr_key") != F.col("company_key")))
    return (joined.groupBy("primary_di", "company_name", "brand_name", "gudid_catalogue", "gudid_model", "gudid_description")
            .agg(F.expr("mode(IMPLANT_DESCRIPTION)").alias("h_desc"), F.expr("mode(MANUFACTURER)").alias("h_mfr"),
                 F.expr("mode(CATALOGUE_NUMBER)").alias("h_cat")))


VERIFY_SCHEMA = {"type": "object", "additionalProperties": False, "required": ["n", "verdict", "reason"],
                 "properties": {"n": {"type": "integer"},
                                "verdict": {"type": "string", "enum": ["same_product", "different_product"]},
                                "reason": {"type": "string"}}}


def render_verify(n, it):
    """Both sides of a GUDID match on one numbered line."""
    a = f"A: {it['h_desc'] or ''} | manufacturer: {it['h_mfr'] or ''} | catalogue: {it['h_cat'] or ''}"
    b = (f"B: brand {it['brand_name'] or ''} | company {it['company_name'] or ''} | catalogue "
         f"{it['gudid_catalogue'] or it['gudid_model'] or ''} | {(it['gudid_description'] or '')[:200]}")
    return f"{n}. {a}  ||  {b}"


def stage_verify() -> dict:
    """Give every unjudged catalogue-only GUDID DI a verdict (rule first, then Opus)."""
    verdict_table = f"{LOOKUP}.gudid_match_verdict"
    cands = catalogue_only_candidates().join(
        spark.read.table(verdict_table).select("primary_di"), "primary_di", "left_anti")
    # 1. Rule: canonical manufacturer of the hospital spelling agrees with the GUDID company.
    canon = spark.read.table(f"{LOOKUP}.manufacturer_canonical").select(
        F.col("raw_name").alias("h_mfr"), "canonical_key")
    ruled = (cands.join(canon, "h_mfr", "left")
             .withColumn("gudid_key", F.expr("replace(norm_mfr(company_name), ' ', '')"))
             .withColumn("rule_match", (F.length("canonical_key") >= 5) & (F.length("gudid_key") >= 5) & (
                 F.col("gudid_key").contains(F.col("canonical_key")) | F.col("canonical_key").contains(F.col("gudid_key")))))
    rule_rows = (ruled.where("rule_match")
                 .select("primary_di", F.lit("same_product").alias("verdict"),
                         F.lit("canonical manufacturer matches GUDID company").alias("reason"),
                         F.concat_ws(" | ", "h_desc", "h_mfr", "h_cat").alias("hospital_basis"),
                         F.lit("rule_canonical_manufacturer").alias("method"), F.lit(None).cast("string").alias("model_name"),
                         F.lit("dpv1-rule-2026-11-30.1").alias("prompt_version"), F.current_timestamp().alias("verified_at")))
    n_rule = append_new(rule_rows, verdict_table, ["primary_di"], VERDICT_COMMENT)
    # 2. Opus for the rest.
    todo = [r.asDict() for r in ruled.where("NOT coalesce(rule_match, false)").collect()]
    for it in todo:
        it["id"] = it["primary_di"]
    answers = run_llm(OPUS, "high", prompt_text(PROMPT_VERIFY), todo, render_verify, VERIFY_SCHEMA,
                      batch_size=20, intro="Check every numbered match:")
    rows = [(it["primary_di"], answers[it["id"]]["verdict"], answers[it["id"]]["reason"],
             " | ".join(str(it[k] or "") for k in ("h_desc", "h_mfr", "h_cat")), "llm", OPUS, PROMPT_VERIFY)
            for it in todo if it["id"] in answers]
    n_llm = 0
    if rows:
        df = (spark.createDataFrame(rows, "primary_di string, verdict string, reason string, hospital_basis string, "
                                          "method string, model_name string, prompt_version string")
              .withColumn("verified_at", F.current_timestamp()))
        n_llm = append_new(df, verdict_table, ["primary_di"], VERDICT_COMMENT)
    return {"candidates": len(todo) + n_rule, "rule_verdicts": n_rule, "llm_verdicts": n_llm,
            "held_for_next_run": len(todo) - n_llm}


VERDICT_COMMENT = ("Verdict per GUDID primary DI on whether it is the same product as the implant it was matched to "
                   "by catalogue number alone: rule (canonical manufacturer agrees) or Claude Opus 5.5. Read by "
                   "Bronze/device_pipeline (DEVICE_PRODUCT_V1 gate). Insert-only cache.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `build` 1: canonical manufacturers
# MAGIC Rule clusters (normalised key without spaces), then the LLM (Sonnet; Opus re-checks low confidence) for clusters
# MAGIC it has not seen, then the canonical name collapsed by `norm_mfr` so spelling variants of the answer merge.

# COMMAND ----------

MFR_SCHEMA = {"type": "object", "additionalProperties": False,
              "required": ["n", "entity_type", "canonical_manufacturer", "parent_company", "confidence"],
              "properties": {"n": {"type": "integer"},
                             "entity_type": {"type": "string", "enum": ["manufacturer", "distributor_or_supplier",
                                                                       "product_or_brand", "unknown_or_placeholder"]},
                             "canonical_manufacturer": {"type": "string"}, "parent_company": {"type": "string"},
                             "confidence": {"type": "string", "enum": ["high", "medium", "low"]}}}


def render_mfr(n, it):
    """One manufacturer cluster per line."""
    others = [s for s in (it["spellings"] or []) if s != it["display"]][:3]
    line = f"{n}. {it['display']}"
    if others:
        line += f" | other spellings: {'; '.join(others)}"
    return line + f" | records: {it['n_rows']}"


def build_manufacturers() -> dict:
    """Refresh the manufacturer alias -> canonical table, asking the LLM only about new clusters."""
    raw = (spark.read.table(SRC_IMPLANTS).select(F.trim("MANUFACTURER").alias("raw_name"), F.lit("implant_form").alias("source"))
           .unionByName(spark.read.table(SRC_MEDICONNECT).select(F.trim("MANUFACTURER").alias("raw_name"), F.lit("mediconnect").alias("source")))
           .where("raw_name <> ''").groupBy("raw_name", "source").agg(F.count("*").alias("n_rows"))
           .withColumn("cluster_key", F.expr("replace(norm_mfr(raw_name), ' ', '')"))
           .where("cluster_key IS NOT NULL"))
    clusters = raw.groupBy("cluster_key").agg(F.max_by("raw_name", "n_rows").alias("display"),
                                              F.sum("n_rows").alias("n_rows"),
                                              F.slice(F.array_sort(F.collect_set("raw_name")), 1, 4).alias("spellings"))
    cache = f"{LOOKUP}.llm_manufacturer"
    new = clusters.join(spark.read.table(cache).select("cluster_key"), "cluster_key", "left_anti").orderBy("cluster_key")
    items = [dict(r.asDict(), id=r["cluster_key"]) for r in new.collect()]
    system = prompt_text(PROMPT_MANUFACTURER)
    first = run_llm(SONNET, "low", system, items, render_mfr, MFR_SCHEMA, batch_size=50,
                    intro="Normalise every numbered manufacturer:")
    low = [it for it in items if it["id"] in first and first[it["id"]]["confidence"] == "low"]
    second = run_llm(OPUS, "high", system, low, render_mfr, MFR_SCHEMA, intro="Normalise every numbered manufacturer:")
    rows = []
    for it in items:
        ans, model = (second[it["id"]], OPUS) if it["id"] in second else (first.get(it["id"]), SONNET)
        if ans is None or (it["id"] in {l["id"] for l in low} and it["id"] not in second):
            continue  # unanswered, or low-confidence still awaiting Opus: ask again next run
        rows.append((it["id"], ans["entity_type"], ans["canonical_manufacturer"].strip() or None,
                     ans["parent_company"].strip() or None, ans["confidence"], model, it["id"] in second, PROMPT_MANUFACTURER))
    if rows:
        append_new(spark.createDataFrame(rows, "cluster_key string, entity_type string, canonical_manufacturer string, "
                                               "parent_company string, confidence string, model_name string, "
                                               "opus_rechecked boolean, prompt_version string")
                   .withColumn("answered_at", F.current_timestamp()),
                   cache, ["cluster_key"], "LLM answer per manufacturer rule cluster (insert-only cache).")
    # Canonical table: LLM canonical name keyed by norm_mfr; display = most-used spelling of that key.
    llm = spark.read.table(cache)
    gudid_keys = (spark.read.table(f"{GUDID}.device").select(F.col("companyname"))
                  .withColumn("cluster_key", F.expr("replace(norm_mfr(companyname), ' ', '')"))
                  .groupBy("cluster_key").agg(F.first("companyname").alias("gudid_company_name")))
    joined = (raw.join(llm, "cluster_key", "left").join(gudid_keys, "cluster_key", "left")
              .withColumn("llm_canonical", F.when(F.col("entity_type").isin("manufacturer", "product_or_brand"),
                                                  F.col("canonical_manufacturer")))
              .withColumn("canonical_key", F.coalesce(F.expr("replace(norm_mfr(llm_canonical), ' ', '')"), F.col("cluster_key"))))
    display = (joined.where("llm_canonical IS NOT NULL").groupBy("canonical_key")
               .agg(F.max_by("llm_canonical", "n_rows").alias("canonical_display"),
                    F.max_by("parent_company", "n_rows").alias("parent_display")))
    cluster_display = raw.groupBy("cluster_key").agg(F.max_by("raw_name", "n_rows").alias("cluster_display"))
    out = (joined.join(display, "canonical_key", "left").join(cluster_display, "cluster_key", "left")
           .select("raw_name", "source", "n_rows", "cluster_key", "canonical_key", "entity_type",
                   F.coalesce("canonical_display", "gudid_company_name", "cluster_display").alias("canonical_manufacturer"),
                   F.coalesce("parent_display", "parent_company").alias("parent_company"),
                   F.when(F.col("canonical_display").isNotNull(), F.concat(F.lit("llm_"), "model_name"))
                    .when(F.col("gudid_company_name").isNotNull(), F.lit("rule_gudid_company_key"))
                    .otherwise(F.lit("rule_normalised_cluster")).alias("canonical_method"),
                   F.col("confidence").alias("llm_confidence"), "prompt_version"))
    merge_replace(out, f"{LOOKUP}.manufacturer_canonical", ["raw_name", "source"],
                  "Raw manufacturer spelling -> canonical manufacturer and parent company (rules, then LLM cache).")
    return {"new_clusters": len(items), "answered": len(rows)}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `build` 2: theatre devices at device grain (bronze)
# MAGIC SurgiNet perioperative documentation records each device field as its own text event (a chest drain = size,
# MAGIC site, product number, batch, collection device, secured with, comments). Walking each parent document's
# MAGIC section in event order, a new device starts when a field repeats or the event gap exceeds 100.
# MAGIC Text: values of 100 characters or less have no anonymised version and are used as recorded; longer values use
# MAGIC the anonymised text (ANON_TEXT_PUBLISH ruling, 2026-11-30). Picklist fields (skin closure type, pacing wire)
# MAGIC come from coded nomenclature results: one device per selected value.

# COMMAND ----------

# section, event code, role in the device row, device kind, use type, one-device-per-row.
PERIOP_FIELDS = [
    ("CDT", 71838217, "size", "chest_drain", "single_use_procedural", False),
    ("CDT", 71838302, "body_site", "chest_drain", "single_use_procedural", False),
    ("CDT", 71842773, "product_number", "chest_drain", "single_use_procedural", False),
    ("CDT", 71842774, "batch_number", "chest_drain", "single_use_procedural", False),
    ("CDT", 71837727, "collection_device", "chest_drain", "single_use_procedural", False),
    ("CDT", 71842795, "secured_with", "chest_drain", "single_use_procedural", False),
    ("CDT", 71837731, "comments", "chest_drain", "single_use_procedural", False),
    ("UCATH", 71837994, "descriptor", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71837996, "size", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71838218, "body_site", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71842597, "product_number", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71842604, "batch_number", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71838220, "collection_device", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71842605, "secured_with", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71838121, "retention", "urinary_catheter", "single_use_procedural", False),
    ("UCATH", 71838321, "comments", "urinary_catheter", "single_use_procedural", False),
    ("ITD", 71837703, "descriptor", "instrument_tray", "reusable_instrument", False),
    ("ITD", 71837706, "tray_number", "instrument_tray", "reusable_instrument", False),
    ("ITD", 71837708, "sterilisation_batch", "instrument_tray", "reusable_instrument", False),
    ("OE", 71835261, "descriptor", "theatre_equipment", "capital_equipment", False),
    ("OE", 325617157, "descriptor_standard", "theatre_equipment", "capital_equipment", False),
    ("OE", 325617171, "descriptor_extra", "theatre_equipment", "capital_equipment", False),
    ("OE", 71834850, "unit_number", "theatre_equipment", "capital_equipment", False),
    ("OE", 71835372, "loan_item", "theatre_equipment", "capital_equipment", False),
    ("OE", 71835374, "comments", "theatre_equipment", "capital_equipment", False),
    ("Dth", 71834985, "unit_number", "diathermy", "capital_equipment", False),
    ("Dth", 71834983, "mode", "diathermy", "capital_equipment", False),
    ("Dth", 71834990, "body_site", "diathermy", "capital_equipment", False),
    ("Tq", 3017297, "body_site", "tourniquet", "capital_equipment", False),
    ("Tq", 3017290, "size", "tourniquet", "capital_equipment", False),
    ("Tq", 3017296, "setting", "tourniquet", "capital_equipment", False),
    ("CD", 71837806, "descriptor", "wound_closure", "single_use_procedural", True),
    ("CD", 71838530, "descriptor", "wound_dressing", "single_use_procedural", True),
    ("Pk", 3017233, "descriptor", "wound_packing", "single_use_procedural", True),
    ("DRT", 71838143, "descriptor", "drain_tube", "single_use_procedural", True),
    ("HCI", 71842614, "descriptor", "high_cost_item", "single_use_procedural", True),
    ("Cardiac", 81338800, "descriptor", "temporary_pacing_wire", "single_use_procedural", True),
]
ROLES = ["descriptor_extra", "product_number", "batch_number", "size", "body_site", "tray_number", "sterilisation_batch",
         "unit_number", "loan_item", "mode", "setting", "collection_device", "secured_with", "retention", "comments"]


def build_theatre_devices() -> dict:
    """bronze map_theatre_device: one row per theatre device."""
    fields = spark.createDataFrame(PERIOP_FIELDS, "section string, EVENT_CD long, role string, device_kind string, "
                                                  "device_use_type string, per_row boolean")
    ev = spark.read.table(SRC_TEXT_EVENTS)
    src = (ev.join(F.broadcast(fields), "EVENT_CD")
           # Active rows only: not deleted in the chart, current version, still present in the source.
           .where("coalesce(RECORD_STATUS_DISPLAY, '') <> 'Deleted'")
           .where("coalesce(CLINICAL_EVENT_VALID_UNTIL_DT_TM, timestamp'2100-12-31') >= timestamp'2100-01-01'")
           .where("coalesce(STRING_RESULT_VALID_UNTIL_DT_TM, timestamp'2100-12-31') >= timestamp'2100-01-01'")
           .where("NOT coalesce(SOURCE_DELETED_IND, false)")
           .withColumn("value_text", F.expr(
               "CASE WHEN length(trim(TEXT_RESULT)) <= 100 THEN nullif(trim(TEXT_RESULT), '') "
               "WHEN anon_status = 'anonymized' THEN nullif(trim(anon_text_result), '') END"))
           .where("value_text IS NOT NULL")
           .groupBy("EVENT_ID")
           .agg(*[F.first(c).alias(c) for c in ("PERSON_ID", "ENCNTR_ID", "PARENT_EVENT_ID", "EVENT_START_DT_TM",
                                               "EVENT_START_DT_TM_LOCAL", "value_text", "section", "role",
                                               "device_kind", "device_use_type", "per_row")])
           .withColumn("SEQUENCE_NBR", F.lit(0).cast("bigint")))
    # Picklist fields (skin closure type, pacing wire) are coded nomenclature results: one device per selection.
    nomen = (spark.read.table(SRC_NOMEN_EVENTS).join(F.broadcast(fields), "EVENT_CD")
             .where("coalesce(RECORD_STATUS_DISPLAY, '') <> 'Deleted'")
             .where("coalesce(least(CE_VALID_UNTIL_DT_TM, CR_VALID_UNTIL_DT_TM), timestamp'2100-12-31') >= timestamp'2100-01-01'")
             .where("NOT coalesce(SOURCE_DELETED_IND, false)")
             .withColumn("value_text", F.expr("nullif(trim(SOURCE_STRING), '')"))
             .where("value_text IS NOT NULL")
             .groupBy("EVENT_ID", "SEQUENCE_NBR")
             .agg(*[F.first(c).alias(c) for c in ("PERSON_ID", "ENCNTR_ID", "PARENT_EVENT_ID", "EVENT_START_DT_TM",
                                                 "EVENT_START_DT_TM_LOCAL", "value_text", "section", "role",
                                                 "device_kind", "device_use_type", "per_row")])
             .withColumn("SEQUENCE_NBR", F.col("SEQUENCE_NBR").cast("bigint")))
    src = src.unionByName(nomen)
    src.createOrReplaceTempView("_dpv1_periop_src")
    grouped = spark.sql("""
        WITH g AS (
          SELECT PARENT_EVENT_ID, section,
                 aggregate(array_sort(collect_list(struct(EVENT_ID AS event_id, role))),
                   named_struct('dev', 0, 'seen', CAST(array() AS ARRAY<STRING>), 'last', CAST(NULL AS BIGINT),
                                'out', CAST(array() AS ARRAY<STRUCT<event_id: BIGINT, dev: INT>>)),
                   (acc, x) -> CASE
                     WHEN acc.last IS NOT NULL AND (array_contains(acc.seen, x.role) OR x.event_id - acc.last > 100)
                       THEN named_struct('dev', acc.dev + 1, 'seen', array(x.role), 'last', x.event_id,
                                         'out', concat(acc.out, array(named_struct('event_id', x.event_id, 'dev', acc.dev + 1))))
                     ELSE named_struct('dev', acc.dev, 'seen', concat(acc.seen, array(x.role)), 'last', x.event_id,
                                       'out', concat(acc.out, array(named_struct('event_id', x.event_id, 'dev', acc.dev))))
                   END,
                   acc -> acc.out) AS assignments
          FROM _dpv1_periop_src WHERE NOT per_row GROUP BY PARENT_EVENT_ID, section)
        SELECT s.*, concat(s.section, ':', s.PARENT_EVENT_ID, ':', a.dev) AS device_group
        FROM _dpv1_periop_src s
        JOIN (SELECT PARENT_EVENT_ID, section, inline(assignments) FROM g) a
          ON a.PARENT_EVENT_ID = s.PARENT_EVENT_ID AND a.section = s.section AND a.event_id = s.EVENT_ID
        UNION ALL
        SELECT s.*, concat(s.section, ':', s.EVENT_ID, ':', s.SEQUENCE_NBR) AS device_group FROM _dpv1_periop_src s WHERE s.per_row""")
    pick = lambda role: F.min_by(F.when(F.col("role") == role, F.col("value_text")),
                                 F.when(F.col("role") == role, F.col("EVENT_ID")))
    devices = (grouped.groupBy("device_group").agg(
        # Stable key: multi-field devices by their first event; one-per-row devices by event + selection number.
        F.when(F.first("per_row"), F.concat(F.lit("periop:"), F.col("device_group")))
         .otherwise(F.concat(F.lit("periop:"), F.min_by("section", "EVENT_ID"), F.lit(":"), F.min("EVENT_ID")))
         .alias("THEATRE_DEVICE_KEY"),
        F.first("PERSON_ID").alias("PERSON_ID"), F.first("ENCNTR_ID").alias("ENCNTR_ID"),
        F.first("PARENT_EVENT_ID").alias("PARENT_EVENT_ID"), F.first("section").alias("SECTION"),
        F.first("device_kind").alias("DEVICE_KIND"), F.first("device_use_type").alias("DEVICE_USE_TYPE"),
        F.min("EVENT_START_DT_TM").alias("EVENT_DT_TM"), F.min("EVENT_START_DT_TM_LOCAL").alias("EVENT_DT_TM_LOCAL"),
        F.coalesce(pick("descriptor"), pick("descriptor_standard")).alias("DESCRIPTOR"),
        *[pick(r).alias(r.upper()) for r in ROLES],
        F.count("*").alias("SOURCE_FIELD_COUNT"),
        F.array_sort(F.collect_list("EVENT_ID")).alias("SOURCE_EVENT_IDS"))
        .drop("device_group")
        .withColumn("BUILD_VERSION", F.lit(BUILD_VERSION)))
    merge_replace(devices, f"{BRONZE}.map_theatre_device", ["THEATRE_DEVICE_KEY"],
                  "SurgiNet perioperative devices at device grain (drains, catheters, instrument trays, equipment, "
                  "diathermy, tourniquets, closures, dressings, packing, drains/tubes, high-cost items, pacing wires), "
                  "folded from 4_prod.bronze.map_text_events field rows and map_nomen_events picklist selections. DEVICE_PRODUCT_V1.")
    return {"devices": spark.read.table(f"{BRONZE}.map_theatre_device").count()}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `build` 3: exposure -> product link (bronze) and product reference (3_lookup)
# MAGIC Product key precedence: `gudid:<DI>` (UDI barcode, else catalogue + manufacturer, else a verified bronze GUDID
# MAGIC match) > `cat:<manufacturer>|<catalogue>` > `desc:<manufacturer>|<description>`; MediConnect `mc:`; theatre
# MAGIC `periop:<kind>|<product number or descriptor>`.

# COMMAND ----------

def build_exposure_product() -> None:
    """bronze map_device_exposure_product: every device exposure linked to its product key."""
    spark.sql(f"""
    CREATE OR REPLACE TEMPORARY VIEW _dpv1_gudid_cat AS
    WITH k AS (
      SELECT replace(norm_mfr(companyname), ' ', '') AS company_key,
             norm_catalogue(coalesce(nullif(trim(catalognumber), ''), versionmodelnumber)) AS catalogue_key,
             primarydi AS primary_di, devicecommdistributionstatus AS distribution_status,
             try_cast(publicversiondate AS DATE) AS public_version_date
      FROM {GUDID}.device)
    SELECT company_key, catalogue_key,
           min_by(primary_di, struct(CASE WHEN distribution_status = 'In Commercial Distribution' THEN 0 ELSE 1 END,
                                     -datediff(public_version_date, DATE'2000-01-01'), primary_di)) AS primary_di
    FROM k WHERE company_key IS NOT NULL AND catalogue_key IS NOT NULL AND length(catalogue_key) >= 4
    GROUP BY company_key, catalogue_key""")
    df = spark.sql(f"""
    WITH implant AS (
      SELECT d.EVENT_ID, d.PERSON_ID, d.ENCNTR_ID, d.IMPLANT_DT_TM, d.IMPLANT_DESCRIPTION, d.MANUFACTURER,
             d.CATALOGUE_NUMBER, d.UDI_DI, d.UDI_STANDARD, a.cluster_key AS mfr_key,
             norm_catalogue(d.CATALOGUE_NUMBER) AS catalogue_key, norm_text(d.IMPLANT_DESCRIPTION) AS description_key
      FROM {SRC_IMPLANTS} d
      LEFT JOIN {LOOKUP}.manufacturer_canonical a ON a.source = 'implant_form' AND a.raw_name = trim(d.MANUFACTURER)),
    udi_candidate AS (
      SELECT EVENT_ID, candidate FROM implant
      LATERAL VIEW explode(CASE WHEN UDI_STANDARD = 'GS1' THEN array(UDI_DI, lpad(UDI_DI, 14, '0'))
                                WHEN UDI_STANDARD = 'HIBCC' THEN array(upper(UDI_DI), upper(left(UDI_DI, length(UDI_DI) - 1))) END) c AS candidate
      WHERE UDI_DI IS NOT NULL),
    udi AS (
      SELECT c.EVENT_ID, min(g.primarydi) AS primary_di
      FROM udi_candidate c JOIN {GUDID}.identifiers g ON g.deviceid = c.candidate GROUP BY c.EVENT_ID),
    bronze_di AS (  -- bronze's GUDID match; map_device_mapping already applies the DEVICE_PRODUCT_V1 verification gate
      SELECT m.EVENT_ID, min(m.GUDID_PRIMARY_DI) AS primary_di
      FROM {SRC_DEVICE_MAPPING} m
      JOIN {GUDID}.device d ON d.primarydi = m.GUDID_PRIMARY_DI
      WHERE m.GUDID_PRIMARY_DI IS NOT NULL GROUP BY m.EVENT_ID),
    linked AS (
      SELECT i.*, u.primary_di AS res_udi_di, c.primary_di AS res_cat_di, b.primary_di AS res_bronze_di
      FROM implant i LEFT JOIN udi u ON u.EVENT_ID = i.EVENT_ID
      LEFT JOIN _dpv1_gudid_cat c ON c.company_key = i.mfr_key AND c.catalogue_key = i.catalogue_key
      LEFT JOIN bronze_di b ON b.EVENT_ID = i.EVENT_ID)
    SELECT 'implant_form' AS EXPOSURE_SOURCE, CAST(EVENT_ID AS STRING) AS EXPOSURE_KEY, PERSON_ID, ENCNTR_ID,
           IMPLANT_DT_TM AS EXPOSURE_DT_TM,
           CASE WHEN res_udi_di IS NOT NULL THEN concat('gudid:', res_udi_di)
                WHEN res_cat_di IS NOT NULL THEN concat('gudid:', res_cat_di)
                WHEN res_bronze_di IS NOT NULL THEN concat('gudid:', res_bronze_di)
                WHEN catalogue_key IS NOT NULL AND mfr_key IS NOT NULL THEN concat('cat:', mfr_key, '|', catalogue_key)
                ELSE concat('desc:', coalesce(mfr_key, '?'), '|', coalesce(description_key, '?')) END AS DEVICE_PRODUCT_KEY,
           CASE WHEN res_udi_di IS NOT NULL THEN 'udi_gudid' WHEN res_cat_di IS NOT NULL THEN 'catalogue_manufacturer_gudid'
                WHEN res_bronze_di IS NOT NULL THEN 'bronze_map_gudid_verified'
                WHEN catalogue_key IS NOT NULL AND mfr_key IS NOT NULL THEN 'source_catalogue'
                ELSE 'source_description' END AS PRODUCT_RESOLUTION,
           'implanted' AS DEVICE_USE_TYPE, IMPLANT_DESCRIPTION AS SOURCE_DESCRIPTION,
           MANUFACTURER AS SOURCE_MANUFACTURER, CATALOGUE_NUMBER AS SOURCE_CATALOGUE
    FROM linked
    UNION ALL
    SELECT 'mediconnect', CAST(m.MC_DEVICE_ID AS STRING), m.PERSON_ID, CAST(NULL AS BIGINT), CAST(m.IMPLANTED_DATE_CLEAN AS TIMESTAMP),
           concat('mc:', coalesce(a.cluster_key, '?'), '|', coalesce(norm_text(nullif(m.MODEL_NAME, 'Unknown')), 'UNKNOWN')),
           'source_model', 'implanted', m.MODEL_NAME, m.MANUFACTURER, m.MODEL_CODE
    FROM {SRC_MEDICONNECT} m
    LEFT JOIN {LOOKUP}.manufacturer_canonical a ON a.source = 'mediconnect' AND a.raw_name = trim(m.MANUFACTURER)
    UNION ALL
    SELECT 'periop', THEATRE_DEVICE_KEY, PERSON_ID, ENCNTR_ID, EVENT_DT_TM,
           concat('periop:', DEVICE_KIND, '|', coalesce(norm_catalogue(PRODUCT_NUMBER), norm_text(DESCRIPTOR), '')),
           CASE WHEN PRODUCT_NUMBER IS NOT NULL THEN 'source_product_number'
                WHEN DESCRIPTOR IS NOT NULL THEN 'source_descriptor' ELSE 'device_kind_only' END,
           DEVICE_USE_TYPE, coalesce(DESCRIPTOR, DEVICE_KIND), CAST(NULL AS STRING), PRODUCT_NUMBER
    FROM {BRONZE}.map_theatre_device""")
    merge_replace(df.withColumn("BUILD_VERSION", F.lit(BUILD_VERSION)), f"{BRONZE}.map_device_exposure_product",
                  ["EXPOSURE_SOURCE", "EXPOSURE_KEY"],
                  "Every device exposure (implant form event, MediConnect device, theatre device) linked to its "
                  "product key in 3_lookup.device_product.product, with how the product was resolved. DEVICE_PRODUCT_V1.")


def build_products() -> None:
    """3_lookup product reference (wide) + classification keys; product-level only, no patient data."""
    df = spark.sql(f"""
    WITH exp AS (
      SELECT DEVICE_PRODUCT_KEY AS product_key, first(EXPOSURE_SOURCE) AS product_source,
             first(DEVICE_USE_TYPE) AS device_use_type, first(PRODUCT_RESOLUTION) AS product_resolution,
             count(*) AS n_exposures, count(DISTINCT PERSON_ID) AS n_persons,
             min(EXPOSURE_DT_TM) AS first_exposure_dt_tm, max(EXPOSURE_DT_TM) AS last_exposure_dt_tm,
             mode(SOURCE_DESCRIPTION) AS source_description, mode(SOURCE_MANUFACTURER) AS source_manufacturer,
             mode(SOURCE_CATALOGUE) AS source_catalogue
      FROM {BRONZE}.map_device_exposure_product GROUP BY DEVICE_PRODUCT_KEY),
    bronze_map AS (
      SELECT e.DEVICE_PRODUCT_KEY AS product_key, CAST(mode(m.gmdncode) AS STRING) AS bronze_gmdn_code,
             mode(m.gmdn_name) AS bronze_gmdn_name, mode(m.mapping_layer) AS bronze_mapping_layer,
             mode(m.STANDARD_CONCEPT_ID) AS snomed_concept_id, mode(m.STANDARD_CONCEPT_NAME) AS snomed_concept_name
      FROM {BRONZE}.map_device_exposure_product e
      JOIN {SRC_DEVICE_MAPPING} m ON CAST(m.EVENT_ID AS STRING) = e.EXPOSURE_KEY
      WHERE e.EXPOSURE_SOURCE = 'implant_form' AND m.mapping_layer <> 'UNMAPPED' GROUP BY e.DEVICE_PRODUCT_KEY),
    mfr AS (
      SELECT raw_name, first(canonical_manufacturer) AS canonical_name, first(canonical_method) AS canonical_method,
             first(parent_company) AS parent_company, first(canonical_key) AS canonical_key
      FROM {LOOKUP}.manufacturer_canonical GROUP BY raw_name)
    SELECT x.product_key, x.product_source, x.product_resolution,
           CASE WHEN x.product_key LIKE 'gudid:%' THEN substr(x.product_key, 7) END AS primary_di,
           x.device_use_type, r.brand_name AS registry_brand_name,
           coalesce(x.source_description, r.device_description) AS device_description,
           r.device_description AS registry_device_description,
           coalesce(r.catalog_number, x.source_catalogue) AS catalog_number,
           coalesce(r.company_name, mf.canonical_name, x.source_manufacturer) AS manufacturer_name,
           CASE WHEN r.company_name IS NOT NULL THEN 'registry_gudid' WHEN mf.canonical_name IS NOT NULL THEN mf.canonical_method
                WHEN x.source_manufacturer IS NOT NULL THEN 'source_ehr' END AS manufacturer_source,
           coalesce(mf.canonical_name, r.company_name) AS canonical_manufacturer, mf.parent_company,
           coalesce(mf.canonical_key, replace(norm_mfr(r.company_name), ' ', '')) AS manufacturer_key,
           x.source_manufacturer,
           CASE WHEN x.product_source IN ('implant_form', 'mediconnect') THEN 'yes' ELSE r.is_implantable END AS source_is_implantable,
           r.fda_class AS registry_fda_class, r.fda_medical_specialty AS registry_fda_medical_specialty,
           coalesce(r.gmdn_code, b.bronze_gmdn_code) AS gmdn_code, coalesce(r.gmdn_category, b.bronze_gmdn_name) AS gmdn_category,
           CASE WHEN r.gmdn_code IS NOT NULL THEN 'registry_gudid'
                WHEN b.bronze_gmdn_code IS NOT NULL THEN concat('text_inferred_', lower(b.bronze_mapping_layer)) END AS gmdn_source,
           r.is_single_use, r.mri_safety_status, r.contains_latex, r.is_sterile, r.is_kit, r.is_combination_product,
           b.snomed_concept_id, b.snomed_concept_name,
           x.n_exposures, x.n_persons, x.first_exposure_dt_tm, x.last_exposure_dt_tm,
           CASE WHEN r.primary_di IS NOT NULL THEN r.registry_release END AS registry_release
    FROM exp x
    LEFT JOIN {GUDID}.device_attribute r ON x.product_key LIKE 'gudid:%' AND r.primary_di = substr(x.product_key, 7)
    LEFT JOIN bronze_map b ON b.product_key = x.product_key
    LEFT JOIN mfr mf ON mf.raw_name = trim(x.source_manufacturer)""")
    merge_replace(df, f"{LOOKUP}.product", ["product_key"],
                  "One row per device product (no patient data): registry (GUDID + FDA classification), source and rule "
                  "attributes with their sources. LLM classification in product_classification. DEVICE_PRODUCT_V1.")
    # Classification key per product (scopes classified per product; other theatre kinds once per kind).
    keys = spark.sql(f"""
    WITH p AS (
      SELECT *, CASE WHEN product_source = 'periop' THEN split(substr(product_key, 8), '\\\\|')[0] ELSE product_source END AS cls_scope,
             concat_ws(' ', norm_mfr(source_manufacturer), norm_mfr(canonical_manufacturer), norm_mfr(manufacturer_name)) AS own_mfr_words
      FROM {LOOKUP}.product)
    SELECT product_key, cls_scope, manufacturer_key AS mfr_key, cls_key(device_description, own_mfr_words) AS cls_text,
           sha2(concat_ws('|', cls_scope, coalesce(manufacturer_key, ''), cls_key(device_description, own_mfr_words)), 256) AS cls_key_id,
           'cls-key-2026-11-30.1' AS cls_key_version
    FROM p
    WHERE cls_scope IN ('implant_form', 'mediconnect', 'high_cost_item', 'theatre_equipment', 'drain_tube',
                        'urinary_catheter', 'wound_packing')""")
    merge_replace(keys, f"{LOOKUP}.product_cls_key", ["product_key"],
                  "Product -> classification key (cls_key v1 + manufacturer). Classification runs once per key.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `build` 4: classification of new keys (Sonnet 5.5, Opus 5.5 on low confidence)
# MAGIC Field contract = oxford-pharmacoepi MedicalDeviceClassifier @88c876e (Apache-2.0) plus Barts addendum
# MAGIC (brand, primary material, FDA class, confidence); prompt devcls-2026-11-30.2 in `llm_prompt`.

# COMMAND ----------

FDA = ["Anesthesiology", "Cardiovascular", "Chemistry", "Dental", "Ear, Nose, and Throat (ENT)", "Gastroenterology and Urology",
       "General and Plastic Surgery", "General Hospital", "Hematology", "Immunology", "Neurology",
       "Obstetrical and Gynecological", "Ophthalmic", "Orthopedic", "Pathology", "Physical Medicine", "Radiology",
       "Toxicology", "Other"]
MHRA = ["Oncology, Haematology & Thrombotic Disease", "Immunology, Biocompatibility & Non-Clinical",
        "Vaccines, Infectious Diseases & Diagnostics", "Senses, Movement & Pain",
        "Neuropsychiatric Disorders, Cognition & Mental Health", "Musculoskeletal, Trauma & Cosmetic",
        "Respiratory, Imaging & Critical Care", "Cardiovascular & Fluid Management", "Metabolic & Renal Systems",
        "Gastrointestinal, Nutrition, Endocrine & Fertility", "Other"]
EMA = ["Orthopaedics, traumatology, rehabilitation, rheumatology", "Circulatory system", "Neurology",
       "Respiratory system, anaesthesiology, intensive care", "Endocrinology and diabetes",
       "General and plastic surgery and dentistry", "Obstetrics and gynaecology, including reproductive medicine",
       "Gastroenterology and hepatology", "Nephrology and urology", "Ophthalmology", "In vitro diagnostic medical devices",
       "Paediatrics and rare diseases", "Other"]
EMDN = ["A - Devices for Administration, Withdrawal and Collection", "B - Haematology and Haemotransfusion Devices",
        "C - Cardiocirculatory System Devices", "D - Disinfectants, Antiseptics, Sterilising Agents and Detergents",
        "F - Dialysis Devices", "G - Gastrointestinal Devices", "H - Suture Devices", "J - Active-Implantable Devices",
        "K - Endotherapy and Electrosurgical Devices", "L - Reusable Surgical Instruments",
        "M - Devices for General and Specialist Dressings", "N - Nervous and Medullary Systems Devices",
        "P - Implantable Prosthetic and Osteosynthesis Devices", "Q - Dental, Ophthalmologic and ENT Devices",
        "R - Respiratory and Anaesthesia Devices", "S - Sterilisation Devices",
        "T - Patient Protective Equipment and Incontinence Aids", "U - Devices for Urogenital System",
        "V - Various Medical Devices", "W - In Vitro Diagnostic Medical Devices",
        "X - Products Without an Intended Medical Purpose (Annex XVI)", "Y - Devices for Persons with Disabilities",
        "Z - Medical Equipment and Related Accessories, Software and Consumables", "Other"]
CLASSES = ["Class I", "Class IIa", "Class IIb", "Class III", "IVD (Class A)", "IVD (Class B)", "IVD (Class C)", "IVD (Class D)"]
NA = ["Not Applicable"]
_enum = lambda values: {"type": "string", "enum": values}
CLS_SCHEMA = {"type": "object", "additionalProperties": False,
              "required": ["n", "is_medical_device", "device_type", "brand_name", "primary_material", "fda_medical_speciality",
                           "mhra_medical_speciality", "ema_medical_speciality", "emdn_category", "device_class", "fda_class",
                           "is_implantable", "is_active", "is_software", "confidence"],
              "properties": {"n": {"type": "integer"}, "is_medical_device": _enum(["yes", "no"]), "device_type": {"type": "string"},
                             "brand_name": {"type": "string"}, "primary_material": {"type": "string"},
                             "fda_medical_speciality": _enum(FDA + NA), "mhra_medical_speciality": _enum(MHRA + NA),
                             "ema_medical_speciality": _enum(EMA + NA), "emdn_category": _enum(EMDN + NA),
                             "device_class": _enum(CLASSES + NA), "fda_class": _enum(["1", "2", "3"] + NA),
                             "is_implantable": _enum(["yes", "no"] + NA), "is_active": _enum(["yes", "no"] + NA),
                             "is_software": _enum(["yes", "no"] + NA), "confidence": _enum(["high", "medium", "low"])}}
SCOPE_TEXT = {"implant_form": "theatre implant record",
              "mediconnect": "cardiac rhythm device registry (pacemakers, ICDs, leads, loop recorders)",
              "high_cost_item": "theatre high-cost item log (consumables, packs and devices used during the operation)",
              "theatre_equipment": "theatre equipment log (equipment used during the operation)",
              "drain_tube": "theatre drains and tubes record (left in the patient after the operation)",
              "urinary_catheter": "theatre urinary catheter record", "wound_packing": "theatre wound packing record",
              "periop_kind": "theatre nursing record, device kind"}


def render_cls(n, it):
    """[record type] desc1 ;; desc2 ;; desc3 | manufacturer | catalogues."""
    line = f"{n}. [{SCOPE_TEXT[it['cls_scope']]}] " + " ;; ".join((d or "")[:120] for d in (it["examples"] or [])[:3])
    if it.get("manufacturer_name"):
        line += f" | manufacturer: {it['manufacturer_name']}"
    if it.get("catalogues"):
        line += " | catalogue: " + "; ".join(it["catalogues"][:3])
    return line


def classify_new_keys() -> dict:
    """Ask Sonnet about classification keys never answered; Opus re-checks Sonnet's low-confidence answers."""
    cache = f"{LOOKUP}.llm_classification"
    todo = spark.sql(f"""
      SELECT k.cls_key_id, first(k.cls_scope) AS cls_scope,
             max_by(coalesce(p.canonical_manufacturer, p.manufacturer_name), p.n_exposures) AS manufacturer_name,
             slice(array_distinct(transform(array_sort(collect_list(struct(-p.n_exposures AS o, p.device_description AS d)),
                   (a, b) -> CASE WHEN a.o < b.o THEN -1 WHEN a.o > b.o THEN 1 ELSE 0 END), x -> x.d)), 1, 3) AS examples,
             slice(array_distinct(filter(transform(array_sort(collect_list(struct(-p.n_exposures AS o, p.catalog_number AS c)),
                   (a, b) -> CASE WHEN a.o < b.o THEN -1 WHEN a.o > b.o THEN 1 ELSE 0 END), x -> x.c), c -> c IS NOT NULL)), 1, 3) AS catalogues
      FROM {LOOKUP}.product_cls_key k JOIN {LOOKUP}.product p USING (product_key)
      LEFT ANTI JOIN {cache} c ON c.cls_id = k.cls_key_id
      WHERE k.cls_text IS NOT NULL
      GROUP BY k.cls_key_id""")
    items = [dict(r.asDict(), id=r["cls_key_id"]) for r in todo.collect()]
    system = prompt_text(PROMPT_CLASSIFY)
    first = run_llm(SONNET, "low", system, items, render_cls, CLS_SCHEMA, workers=12, intro="Classify every numbered item:")
    low = [it for it in items if it["id"] in first and first[it["id"]]["confidence"] == "low"]
    second = run_llm(OPUS, "medium", system, low, render_cls, CLS_SCHEMA, intro="Classify every numbered item:")
    low_ids = {it["id"] for it in low}
    rows = []
    for it in items:
        if it["id"] not in first or (it["id"] in low_ids and it["id"] not in second):
            continue  # unanswered or awaiting Opus: next run
        a, model = (second[it["id"]], OPUS) if it["id"] in second else (first[it["id"]], SONNET)
        rows.append({"cls_id": it["id"], "result_json": json.dumps(a), "sonnet_confidence": first[it["id"]]["confidence"],
                     "opus_rechecked": it["id"] in second, "model_name": model, "prompt_version": PROMPT_CLASSIFY})
    if rows:
        append_new(spark.createDataFrame(rows).withColumn("answered_at", F.current_timestamp()), cache, ["cls_id"],
                   "LLM classification per classification key or theatre kind (insert-only cache; result_json = "
                   "MedicalDeviceClassifier contract + Barts addendum).")
    return {"new_keys": len(items), "answered": len(rows), "opus_rechecks": len(second)}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage `build` 5: product classification + DEVICE_METADATA-shaped product table (3_lookup)
# MAGIC Field precedence: registry (GUDID / FDA classification) > source or rule > LLM. Implant-form and MediConnect
# MAGIC products are implantable unless the LLM says otherwise with high confidence (drill bits, drug-coated balloons,
# MAGIC temporary catheters recorded on the implant form).

# COMMAND ----------

def build_product_metadata() -> None:
    """3_lookup product_metadata: one row per product in DEVICE_METADATA shape with *_source columns."""
    df = spark.sql(f"""
    WITH r AS (
      SELECT cls_id, from_json(result_json, '{CLS_RESULT_DDL}') AS a, model_name, opus_rechecked, prompt_version
      FROM {LOOKUP}.llm_classification),
    c AS (
      SELECT cls_id, a.is_medical_device, a.device_type, nullif(trim(a.brand_name), '') AS brand_name,
             nullif(trim(a.primary_material), '') AS primary_material,
             nullif(a.fda_medical_speciality, 'Not Applicable') AS fda_medical_specialty,
             nullif(a.mhra_medical_speciality, 'Not Applicable') AS mhra_medical_specialty,
             nullif(a.ema_medical_speciality, 'Not Applicable') AS ema_medical_specialty,
             nullif(a.emdn_category, 'Not Applicable') AS emdn_category,
             CASE WHEN a.device_class LIKE 'IVD (Class %' THEN regexp_extract(a.device_class, 'Class ([A-D])', 1)
                  WHEN a.device_class LIKE 'Class %' THEN substr(a.device_class, 7) END AS eu_class,
             nullif(a.fda_class, 'Not Applicable') AS fda_class, nullif(a.is_implantable, 'Not Applicable') AS is_implantable,
             nullif(a.is_active, 'Not Applicable') AS is_active, nullif(a.is_software, 'Not Applicable') AS is_software,
             a.confidence, model_name, opus_rechecked, prompt_version
      FROM r),
    route AS (  -- product -> classification: per key, per theatre kind, or per fixed theatre value
      SELECT k.product_key, 'cls_key' AS cls_route, k.cls_key_id AS cls_id FROM {LOOKUP}.product_cls_key k
      UNION ALL
      SELECT p.product_key, 'theatre_kind', concat('kind:', split(substr(p.product_key, 8), '\\\\|')[0])
      FROM {LOOKUP}.product p WHERE p.product_source = 'periop'
        AND split(substr(p.product_key, 8), '\\\\|')[0] IN ('chest_drain', 'instrument_tray', 'wound_dressing', 'diathermy', 'tourniquet')
      UNION ALL
      SELECT p.product_key, 'theatre_value', concat('kindval:', split(substr(p.product_key, 8), '\\\\|')[0], '|', p.device_description)
      FROM {LOOKUP}.product p WHERE p.product_source = 'periop'
        AND split(substr(p.product_key, 8), '\\\\|')[0] IN ('wound_closure', 'temporary_pacing_wire'))
    SELECT p.product_key, p.product_source, p.product_resolution, p.primary_di, p.device_use_type,
           c.is_medical_device, c.device_type,
           coalesce(p.registry_brand_name, c.brand_name) AS brand_name,
           CASE WHEN p.registry_brand_name IS NOT NULL THEN 'registry_gudid' WHEN c.brand_name IS NOT NULL THEN 'llm' END AS brand_name_source,
           p.device_description, p.registry_device_description, p.catalog_number,
           p.manufacturer_name, p.manufacturer_source, p.canonical_manufacturer, p.parent_company,
           c.primary_material,
           CASE WHEN c.is_implantable = 'no' AND c.confidence = 'high' THEN 'no'
                ELSE coalesce(p.source_is_implantable, c.is_implantable) END AS is_implantable,
           CASE WHEN c.is_implantable = 'no' AND c.confidence = 'high' THEN 'llm_override_of_source'
                WHEN p.product_source IN ('implant_form', 'mediconnect') THEN 'source_implant_record'
                WHEN p.source_is_implantable IS NOT NULL THEN 'registry_gudid'
                WHEN c.is_implantable IS NOT NULL THEN 'llm' END AS is_implantable_source,
           c.is_active, c.is_software,
           coalesce(p.registry_fda_class, c.fda_class) AS fda_class,
           CASE WHEN p.registry_fda_class IS NOT NULL THEN 'registry_gudid_fda_classification' WHEN c.fda_class IS NOT NULL THEN 'llm' END AS fda_class_source,
           c.eu_class,
           coalesce(p.registry_fda_medical_specialty, c.fda_medical_specialty) AS fda_medical_specialty,
           CASE WHEN p.registry_fda_medical_specialty IS NOT NULL THEN 'registry_gudid_fda_classification'
                WHEN c.fda_medical_specialty IS NOT NULL THEN 'llm' END AS fda_medical_specialty_source,
           c.mhra_medical_specialty, c.ema_medical_specialty, CAST(NULL AS STRING) AS emdn_code, c.emdn_category,
           p.gmdn_code, p.gmdn_category, p.gmdn_source,
           p.is_single_use, p.mri_safety_status, p.contains_latex, p.is_sterile, p.is_kit, p.is_combination_product,
           p.snomed_concept_id, p.snomed_concept_name,
           rt.cls_route, c.confidence AS llm_confidence, c.model_name AS llm_model, c.opus_rechecked AS llm_opus_rechecked,
           c.prompt_version AS llm_prompt_version, p.registry_release,
           p.n_exposures, p.n_persons, p.first_exposure_dt_tm, p.last_exposure_dt_tm
    FROM {LOOKUP}.product p
    LEFT JOIN route rt ON rt.product_key = p.product_key
    LEFT JOIN c ON c.cls_id = rt.cls_id""")
    merge_replace(df.withColumn("build_version", F.lit(BUILD_VERSION)), f"{LOOKUP}.product_metadata", ["product_key"],
                  "One row per device product in OMOP DeviceExtension DEVICE_METADATA shape (draft @c8eb052) plus "
                  "proposed extras; each LLM/registry field has its source. Precedence registry > source/rule > LLM.")


CLS_RESULT_DDL = ("n INT, is_medical_device STRING, device_type STRING, brand_name STRING, primary_material STRING, "
                  "fda_medical_speciality STRING, mhra_medical_speciality STRING, ema_medical_speciality STRING, "
                  "emdn_category STRING, device_class STRING, fda_class STRING, is_implantable STRING, is_active STRING, "
                  "is_software STRING, confidence STRING")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run

# COMMAND ----------

summary = {"stage": STAGE, "build_version": BUILD_VERSION}
if STAGE == "verify":
    # Canonical manufacturers first: the verify rule compares them with the GUDID company.
    summary["manufacturers"] = build_manufacturers()
    summary["verify"] = stage_verify()
else:
    assert table_exists(f"{LOOKUP}.manufacturer_canonical"), "run stage=verify first (it builds manufacturer_canonical)"
    summary["theatre_devices"] = build_theatre_devices()
    build_exposure_product()
    build_products()
    summary["classification"] = classify_new_keys()
    build_product_metadata()
summary["llm_spend_usd"] = round(_llm["spent"], 2)
summary["llm_failed_batches"] = _llm["failed_batches"]
summary["llm_last_error"] = _llm["last_error"]
print(json.dumps(summary, default=str))
dbutils.notebook.exit(json.dumps(summary, default=str))

